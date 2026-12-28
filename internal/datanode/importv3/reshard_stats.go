// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

// This file owns the observability of one reshard run: the counters the routing
// side accumulates, their fold into the run metrics, the run summary log, and
// the collection of replay results in sequence order. It is log-only:
// no counter feeds back into planning, packing, or quota.

import (
	"time"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

// reshardRunCounters aggregates per-run observations for the reshard summary
// log. It is log-only: no counter feeds back into planning, packing, or quota,
// so miscounting here can mislead an operator but never corrupts data.
type reshardRunCounters struct {
	fragments    int
	rows         int64
	logicalBytes int64 // sum of published descriptor.LogicalBytes (normalized decoded bytes)
	writtenBytes int64 // sum of the packed writer's uncompressed output, reported
	// alongside logicalBytes so the run log keeps both sides of the packing metric
	sortReadCost  time.Duration
	sortCost      time.Duration
	sortWriteCost time.Duration
	// readWait and routeCost measure source waits and routing including staging.
	readWait  time.Duration
	routeCost time.Duration
	runWall   time.Duration
}

// Publish in dispatch order even when uploads finish out of order.
func (r *reshardPlanExecutor) collectOutcomes() {
	for _, outcome := range r.writer.flushed {
		r.manifest.Fragments = append(r.manifest.Fragments, outcome.descriptor)
		r.counters.fragments++
		r.counters.rows += outcome.descriptor.GetRows()
		r.counters.logicalBytes += outcome.descriptor.GetLogicalBytes()
		r.counters.writtenBytes += int64(outcome.writtenUncompressed)
		if outcome.timings != nil {
			r.counters.sortReadCost += outcome.timings.ReadCost
			r.counters.sortCost += outcome.timings.SortCost
			r.counters.sortWriteCost += outcome.timings.WriteCost
		}
	}
}

// observeRunMetrics reports one finished run's volume and phase latencies.
func (r *reshardPlanExecutor) observeRunMetrics() {
	r.metrics.ObserveReshardRun(ReshardRunObservation{
		Rows:         r.counters.rows,
		LogicalBytes: r.counters.logicalBytes,
		WrittenBytes: r.counters.writtenBytes,
		ReadWait:     r.counters.readWait,
		RouteCost:    r.counters.routeCost,
		FlushWall:    r.writer.flushWall,

		PrepareRead:      time.Duration(r.stageTimings.read.Load()),
		PrepareNormalize: time.Duration(r.stageTimings.normalize.Load()),
		PrepareFunctions: time.Duration(r.stageTimings.functions.Load()),
		PrepareSend:      time.Duration(r.stageTimings.send.Load()),

		SortRead:  r.counters.sortReadCost,
		Sort:      r.counters.sortCost,
		SortWrite: r.counters.sortWriteCost,
	})
}

// logSummary reports one finished run's configuration, volume and phase split.
func (r *reshardPlanExecutor) logSummary() {
	mlog.Info(r.ctx, "import v3 reshard run finished",
		mlog.FieldJobID(r.req.GetJobId()),
		mlog.Int64("taskID", r.req.GetTaskId()),
		mlog.Int64("runID", r.req.GetRunId()),
		mlog.Int64("slot", r.slot),
		mlog.Int64("memoryBudget", r.memoryBudget),
		mlog.Int64("readBasisBytes", r.basis),
		mlog.Int64("writeBufferBytes", r.write.writers.Share),
		mlog.Int64("fragmentMaxRows", r.plan.GetFragmentMaxRows()),
		mlog.Int("buckets", len(r.writer.buckets)),
		mlog.Int("sources", len(r.plan.GetFiles())),
		mlog.Int("fragments", r.counters.fragments),
		mlog.Int64("rows", r.counters.rows),
		mlog.Int64("logicalBytes", r.counters.logicalBytes),
		mlog.Int64("writtenUncompressedBytes", r.counters.writtenBytes),
		mlog.Duration("runWall", r.counters.runWall),
		// Routing side: readWait is time starved by the prepare stage, routeCost
		// covers hashing and local staging.
		mlog.Duration("readWait", r.counters.readWait),
		mlog.Duration("routeCost", r.counters.routeCost),
		mlog.Duration("flushWall", r.writer.flushWall),
		// Prepare stage split: stageRead is the source reader (IO + decode),
		// stageNormalize and stageFunctions are the prepare steps, stageSend is
		// the stage blocked handing off to the routing side.
		mlog.Duration("stageRead", time.Duration(r.stageTimings.read.Load())),
		mlog.Duration("stageNormalize", time.Duration(r.stageTimings.normalize.Load())),
		mlog.Duration("stageFunctions", time.Duration(r.stageTimings.functions.Load())),
		mlog.Duration("stageSend", time.Duration(r.stageTimings.send.Load())),
		mlog.Duration("sortReadCost", r.counters.sortReadCost),
		mlog.Duration("sortCost", r.counters.sortCost),
		mlog.Duration("sortWriteCost", r.counters.sortWriteCost),
	)
}
