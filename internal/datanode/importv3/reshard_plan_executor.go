// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

import (
	"context"
	"path"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	importv3pb "github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// executeReshardPlan is the entry point of one ReshardTask run: it validates the
// plan, derives the run configuration and drives the reshardPlanExecutor. The
// pipeline itself lives below.
func executeReshardPlan(
	ctx context.Context,
	cm storage.ChunkManager,
	req *datapb.ReshardTaskRequest,
	plan *importv3pb.ReshardTaskPlan,
	source, target *indexcgopb.StoragePluginContext,
	metrics *Metrics,
	progress *ReshardProgress,
	memoryBudget int64,
) error {
	executor, err := newReshardPlanExecutor(cm, req, plan, source, target, metrics, progress, memoryBudget)
	if err != nil {
		return err
	}
	return executor.execute(ctx)
}

// reshardPlanExecutor executes one ReshardTask run end to end.
type reshardPlanExecutor struct {
	req  *datapb.ReshardTaskRequest
	plan *importv3pb.ReshardTaskPlan
	cm   storage.ChunkManager

	reshardPolicy
	ctx      context.Context
	writer   *fragmentWriter
	manifest *importv3pb.ReshardManifest
	counters reshardRunCounters
	// stageTimings is the prepare-stage phase breakdown, written by the stage
	// goroutine and read by the summary once every stage is joined.
	stageTimings   reshardStageTimings
	partitionIndex map[int64]int
	routePool      *importv2.HashWorkers
	metrics        *Metrics
	progress       *ReshardProgress
}

func newReshardPlanExecutor(
	cm storage.ChunkManager,
	req *datapb.ReshardTaskRequest,
	plan *importv3pb.ReshardTaskPlan,
	source, target *indexcgopb.StoragePluginContext,
	metrics *Metrics,
	progress *ReshardProgress,
	memoryBudget int64,
) (*reshardPlanExecutor, error) {
	if importutilv2.IsSnapshotSource(plan.GetOptions()) {
		if err := importutilv2.ValidateSnapshotReshardTask(plan.GetFiles(), plan.GetOptions(), plan.GetSnapshotL0Sources()); err != nil {
			return nil, err
		}
		if err := importutilv2.ValidateSnapshotReshardTaskPartitions(plan.GetFiles(), plan.GetPartitionIds()); err != nil {
			return nil, err
		}
	}
	policy, err := getReshardPolicy(req, plan, memoryBudget)
	if err != nil {
		return nil, err
	}
	// The chunk manager and the storage plugin context are run handles the
	// caller supplies, not values derived from the request and the plan.
	policy.source.pluginContext = source
	policy.write.pluginContext = target
	partitionIndex := make(map[int64]int, len(plan.GetPartitionIds()))
	for i, id := range plan.GetPartitionIds() {
		partitionIndex[id] = i
	}
	return &reshardPlanExecutor{
		req:            req,
		plan:           plan,
		cm:             cm,
		reshardPolicy:  *policy,
		manifest:       &importv3pb.ReshardManifest{RunId: req.GetRunId()},
		partitionIndex: partitionIndex,
		metrics:        metrics,
		progress:       progress,
	}, nil
}

// All source readers drain before sorting starts. Publish only after every writer closes.
func (r *reshardPlanExecutor) execute(ctx context.Context) error {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "ImportV3-Reshard",
		trace.WithAttributes(
			attribute.Int64("job_id", r.req.GetJobId()),
			attribute.Int64("task_id", r.req.GetTaskId()),
			attribute.Int64("run_id", r.req.GetRunId()),
		))
	defer span.End()
	r.ctx = ctx
	runStart := time.Now()
	r.writer = newFragmentWriter(ctx, &r.write, len(r.plan.GetVchannels())*len(r.plan.GetPartitionIds()))
	r.writer.spill.Encrypted = r.source.pluginContext != nil || r.write.pluginContext != nil
	defer r.writer.close()
	if err := r.routeSources(); err != nil {
		return err
	}
	if err := r.writer.replay(); err != nil {
		return err
	}
	r.collectOutcomes()
	r.counters.runWall = time.Since(runStart)
	r.observeRunMetrics()
	r.logSummary()
	return publishReshardManifest(ctx, r.cm, r.req, r.manifest)
}

func (r *reshardPlanExecutor) routeSources() error {
	r.routePool = importv2.NewHashWorkers(max(1, hardware.GetCPUNum()))
	defer r.routePool.Close()
	if importutilv2.IsSnapshotSource(r.plan.GetOptions()) {
		// ReaderFactory resolves external snapshot storage via external_spec
		// when present, keeping target cm untouched for fragment writes.
		r.source.cm = r.cm
	} else {
		sourceCM, err := importutilv2.NewSourceChunkManager(r.ctx, r.plan.GetOptions(), r.cm)
		if err != nil {
			return err
		}
		r.source.cm = sourceCM
	}
	source := newReshardSourceStream(r.ctx, &r.source, r.plan.GetFiles(), &r.stageTimings)
	err := source.consume(func(batch *storage.InsertData, file *internalpb.ImportFile) error {
		routeStart := time.Now()
		err := r.route(batch, file)
		r.counters.routeCost += time.Since(routeStart)
		if err != nil {
			return err
		}
		r.progress.AddHashed(file.GetId(), int64(batch.GetRowNum()))
		return nil
	})
	if err != nil {
		return err
	}
	r.counters.readWait = source.readWait
	tailStart := time.Now()
	for i := range r.writer.buckets {
		if err := r.ctx.Err(); err != nil {
			return err
		}
		if err := r.writer.buckets[i].Flush(&r.writer.spill, nil); err != nil {
			return err
		}
	}
	r.counters.routeCost += time.Since(tailStart)
	return nil
}

func (r *reshardPlanExecutor) route(batch *storage.InsertData, file *internalpb.ImportFile) error {
	src := importv2.NewRowBatch(r.write.fragmentSchema, batch)
	partitions := r.plan.GetPartitionIds()
	if targetPartID := file.GetSnapshotSource().GetTargetPartitionId(); targetPartID != 0 {
		partIdx, ok := r.partitionIndex[targetPartID]
		if !ok {
			return merr.WrapErrServiceInternalMsg("snapshot file target partition %d is not in reshard task partitions", targetPartID)
		}
		return importv2.RouteHashRows(r.write.fragmentSchema, r.plan.GetVchannels(), []int64{targetPartID}, batch, r.routePool, func(channel, _ int, rows []int) error {
			return r.writer.buckets[channel*len(partitions)+partIdx].append(r.writer, src, rows)
		})
	}
	return importv2.RouteHashRows(r.write.fragmentSchema, r.plan.GetVchannels(), partitions, batch, r.routePool, func(channel, partition int, rows []int) error {
		return r.writer.buckets[channel*len(partitions)+partition].append(r.writer, src, rows)
	})
}

func publishReshardManifest(ctx context.Context, cm storage.ChunkManager, req *datapb.ReshardTaskRequest, manifest *importv3pb.ReshardManifest) error {
	payload, err := proto.Marshal(manifest)
	if err != nil {
		return merr.WrapErrSerializationFailed(err, "marshal ReshardManifest")
	}
	resultPath := path.Join(cm.RootPath(), metautil.BuildImportReshardResultPath(req.GetJobId(), req.GetTaskId(), req.GetRunId()))
	if err := cm.Write(ctx, resultPath, payload); err != nil {
		if merr.IsMilvusError(err) {
			return merr.Wrap(err, "write ReshardManifest")
		}
		// Write leaves object-store errors unmapped; classify them here so a
		// permanent access/bucket failure fails the task instead of rerunning
		// the whole reshard forever. Unmapped faults become typed IO errors.
		return storage.ToMilvusIoError(resultPath, err)
	}
	return nil
}
