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
	buckets  []bucket
	manifest *importv3pb.ReshardManifest
	counters reshardRunCounters
	// stageTimings is the prepare-stage phase breakdown, written by the stage
	// goroutine and read by the summary once every stage is joined.
	stageTimings reshardStageTimings
	routePool    *importv2.HashWorkers
	metrics      *Metrics
	progress     *ReshardProgress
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
	policy, err := getReshardPolicy(req, plan, memoryBudget)
	if err != nil {
		return nil, err
	}
	// The chunk manager and the storage plugin context are run handles the
	// caller supplies, not values derived from the request and the plan.
	policy.source.pluginContext = source
	policy.write.pluginContext = target
	return &reshardPlanExecutor{
		req:           req,
		plan:          plan,
		cm:            cm,
		reshardPolicy: *policy,
		manifest:      &importv3pb.ReshardManifest{},
		metrics:       metrics,
		progress:      progress,
	}, nil
}

// execute runs the reshard pipeline: read every source through the prepare
// stage, route batches into buckets, cut full buckets as detached writes, then
// publish the manifest once every write has landed.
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
	workers := max(1, hardware.GetCPUNum())
	r.routePool = importv2.NewHashWorkers(workers)
	defer r.routePool.Close()
	r.buckets = make([]bucket, len(r.plan.GetVchannels())*len(r.plan.GetPartitionIds()))
	defer func() {
		// A flushed bucket has transferred its readers to the writer.
		for i := range r.buckets {
			r.buckets[i].close()
		}
	}()
	r.writer = newFragmentWriter(ctx, &r.write)
	defer r.writer.close()
	sourceCM, err := importutilv2.NewSourceChunkManager(r.ctx, r.plan.GetOptions(), r.cm)
	if err != nil {
		return err
	}
	r.source.cm = sourceCM
	source := newReshardSourceStream(r.ctx, &r.source, r.plan.GetFiles(), r.writer, &r.stageTimings)
	err = source.consume(func(batch *storage.InsertData, file *internalpb.ImportFile) error {
		routeStart := time.Now()
		err := r.route(batch)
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
	partitions := len(r.plan.GetPartitionIds())
	for i := range r.buckets {
		if err := r.buckets[i].flush(r.writer, i/partitions, i%partitions); err != nil {
			return err
		}
	}
	if err := r.writer.wait(); err != nil {
		return err
	}
	r.collectOutcomes()
	r.counters.runWall = time.Since(runStart)
	r.observeRunMetrics()
	r.logSummary()
	return publishReshardManifest(ctx, r.cm, r.req, r.manifest)
}

func (r *reshardPlanExecutor) route(batch *storage.InsertData) error {
	src := importv2.NewRowBatch(r.write.fragmentSchema, batch)
	partitions := r.plan.GetPartitionIds()
	return importv2.RouteHashRows(r.write.fragmentSchema, r.plan.GetVchannels(), partitions, batch, r.routePool, func(channel, partition int, rows []int) error {
		return r.buckets[channel*len(partitions)+partition].append(r.writer, channel, partition, src, rows)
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
