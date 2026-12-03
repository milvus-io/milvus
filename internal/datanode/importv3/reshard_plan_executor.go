// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

// This file owns the execution of one ReshardTask run. The executor is pure
// orchestration: per source batch it routes into the bucket table, reports
// progress, and spills under memory pressure, then cuts every remaining bucket
// and lets the writer publish. The work it drives is split across three objects,
// each hiding its own complexity:
//
//   - sourceStream (reshard_source.go): every file as one stream of prepared
//     batches -- the prepare goroutine, the file switch, and the read-side stop
//     checks in one place.
//   - bucketTable (reshard_bucket.go): add / cutIfCrossing / cutAll / spillWhile,
//     owning the accounted bytes of the buckets.
//   - fragmentWriter (reshard_fragment_writer.go): the detached writes -- seq,
//     first error, in-flight bytes -- around a plain writeFragment.
//
// Everything they share is immutable and derived once by deriveReshardPolicies
// (reshard_policy.go): a fragmentPolicy for cut, a memoryPolicy for spill, and
// the write/source specs. The run's live set is computed, never a shared counter:
// resident = bucketTable.memBytes + fragmentWriter.inflight.

import (
	"context"
	"os"
	"path"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	importv3pb "github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// importV3SpillRootDir is the node-local root of Import V3 reshard spill files.
// It must live outside the import_v3 prefix: with common.storageType=local the
// chunk-manager root and the local storage path are the same directory, and
// reshard's durable output (fragments and manifests) is written under
// <root>/import_v3/<job>/... — a startup cleanup of that prefix would delete
// finished work.
const importV3SpillRootDir = "import_v3_spill"

// CleanImportV3Prefixes removes the local Import V3 spill root left by previous
// process runs. DataNode V3 task state is memory-only and is never recovered
// from local spill files, so after restart every file under the spill root is
// garbage by definition. Only the spill root is touched: the import_v3 prefix is
// shared with durable reshard output under local storage (see
// importV3SpillRootDir).
func CleanImportV3Prefixes() {
	root := path.Join(paramtable.Get().LocalStorageCfg.Path.GetValue(), importV3SpillRootDir)
	if err := os.RemoveAll(root); err != nil {
		mlog.Warn(context.TODO(), "failed to clean import v3 local root", mlog.String("root", root), mlog.Err(err))
		return
	}
	mlog.Info(context.TODO(), "cleaned import v3 local root", mlog.String("root", root))
}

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
) error {
	executor, err := newReshardPlanExecutor(cm, req, plan, source, target, metrics, progress)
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

	// Immutable per-run configuration, derived once from the request, the plan
	// and the live parameters.
	slot     int64
	fragment fragmentPolicy
	memory   memoryPolicy
	source   sourceSpec
	write    writeSpec

	ctx      context.Context // run ctx, set by execute(); bounds every stage
	spillMgr *SpillManager
	writer   *fragmentWriter
	buckets  *bucketTable
	manifest *importv3pb.ReshardManifest
	counters reshardRunCounters
	// stageTimings is the prepare-stage phase breakdown, written by the stage
	// goroutine and read by the summary once every stage is joined.
	stageTimings reshardStageTimings
	fragmentSeq  int64
	bucketMu     sync.Mutex
	routeWorkers int
	routePool    *importv2.HashWorkers
	metrics      *Metrics
	progress     *ReshardProgress
}

// newReshardPlanExecutor derives the run configuration. It performs no IO: spill
// setup and the write pool are created by execute.
func newReshardPlanExecutor(
	cm storage.ChunkManager,
	req *datapb.ReshardTaskRequest,
	plan *importv3pb.ReshardTaskPlan,
	source, target *indexcgopb.StoragePluginContext,
	metrics *Metrics,
	progress *ReshardProgress,
) (*reshardPlanExecutor, error) {
	policy, err := getReshardPolicy(req, plan)
	if err != nil {
		return nil, err
	}
	// The chunk manager and the storage plugin context are run handles the
	// caller supplies, not values derived from the request and the plan.
	policy.source.cm = cm
	policy.source.pluginContext = source
	policy.write.pluginContext = target
	return &reshardPlanExecutor{
		req:      req,
		plan:     plan,
		cm:       cm,
		slot:     policy.slot,
		fragment: policy.fragment,
		memory:   policy.memory,
		source:   policy.source,
		write:    policy.write,
		manifest: &importv3pb.ReshardManifest{},
		metrics:  metrics,
		progress: progress,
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
	r.routeWorkers = max(1, hardware.GetCPUNum())
	r.routePool = importv2.NewHashWorkers(r.routeWorkers)
	defer r.routePool.Close()

	spillMgr, err := NewSpillManager(r.write.spillRoot, r.write.fragmentSchema, r.write.spillStreams)
	if err != nil {
		return err
	}
	r.spillMgr = spillMgr
	defer func() { _ = r.spillMgr.Close() }()
	r.writer = newFragmentWriter(ctx, &r.write, r.spillMgr)
	// Registered after the spillManager.Close defer, so the run cancels, joins
	// every write, and only then closes the spill manager (which removes its
	// directory).
	defer r.writer.close()
	r.buckets = newBucketTable(&r.fragment, int64(len(r.plan.GetPartitionIds())))
	sourceCM, err := importutilv2.NewSourceChunkManager(r.ctx, r.plan.GetOptions(), r.cm)
	if err != nil {
		return err
	}
	r.source.cm = sourceCM
	source := newReshardSourceStream(r.ctx, &r.source, r.plan.GetFiles(), r.writer, &r.stageTimings)
	defer r.buckets.releaseRecords()
	err = source.consume(func(batch *storage.InsertData, file *internalpb.ImportFile, window bool) error {
		routeStart := time.Now()
		err := r.routeSource(batch, window)
		r.counters.routeCost += time.Since(routeStart)
		if err != nil {
			return err
		}
		r.progress.AddHashed(file.GetId(), int64(batch.GetRowNum()))
		return r.spillByMemory()
	})
	if err != nil {
		return err
	}
	r.counters.readWait = source.readWait
	if err := r.cutAll(); err != nil {
		return err
	}
	// Every fragment write is detached, so the run joins them before it
	// publishes: the manifest is complete only once the last fragment is on
	// object storage, and the spill manager has to outlive its last reader.
	if err := r.writer.wait(); err != nil {
		return err
	}
	r.collectOutcomes()
	r.counters.runWall = time.Since(runStart)
	r.observeRunMetrics()
	r.logSummary()
	return publishReshardManifest(ctx, r.cm, r.req, r.manifest)
}

// resident is the run's live accounted set: the bytes the buckets still hold plus
// the bytes their detached writes have not released. It is computed, not a shared
// counter, so a spill can only reclaim memory the buckets actually hold.
func (r *reshardPlanExecutor) resident() int64 {
	return r.buckets.memBytes() + r.writer.inflightBytes()
}

// route hashes one prepared batch into buckets and applies the per-destination
// cut and the run's whole-task spill ceiling.
func (r *reshardPlanExecutor) route(batch *storage.InsertData) error {
	return r.routeSource(batch, false)
}

func (r *reshardPlanExecutor) routeSource(batch *storage.InsertData, window bool) error {
	pool := r.routePool
	if pool == nil {
		pool = importv2.NewHashWorkers(1)
		defer pool.Close()
	}
	return importv2.RouteHashRows(r.write.fragmentSchema, r.plan.GetVchannels(), r.plan.GetPartitionIds(), batch, pool, func(channel, partition int, indices []int) error {
		limit := max(int64(1), min(r.fragment.target, r.fragment.sortInput))
		fields := make([]storage.FieldData, 0, len(batch.Data))
		for _, f := range batch.Data {
			fields = append(fields, f)
		}
		for len(indices) > 0 {
			if err := r.ctx.Err(); err != nil {
				return err
			}
			n := len(indices)
			if window {
				n = fragmentRows(fields, indices, limit)
			}
			data, err := storage.NewInsertDataBuilder(r.write.fragmentSchema).WithCapacity(n).WithFunctionOutputFields().Build()
			if err != nil {
				return err
			}
			if err := data.CopyFrom(batch, indices[:n]); err != nil {
				return err
			}
			if err := r.appendBucketPiece(bucketKey{channel, partition}, data, window && n < len(indices)); err != nil {
				return err
			}
			indices = indices[n:]
		}
		return nil
	})
}

// fragmentRows counts a source-order prefix fitting the decoded output target.
func fragmentRows(fields []storage.FieldData, indices []int, limit int64) int {
	var total int64
	for i, row := range indices {
		for _, field := range fields {
			total += int64(field.GetRowSize(row))
		}
		if i > 0 && total > limit {
			return i
		}
	}
	return len(indices)
}

// Each bucket has one producer. Serialize the shared spill accounting and manifest sequence.
func (r *reshardPlanExecutor) appendBucketPiece(key bucketKey, data *storage.InsertData, full bool) error {
	logical := int64(data.GetMemorySize())
	return r.appendPiece(key, piece{mem: data, rows: int64(data.GetRowNum()), logical: logical, accounted: logical + r.fragment.overhead}, full)
}

func (r *reshardPlanExecutor) appendPiece(key bucketKey, p piece, full bool) error {
	r.bucketMu.Lock()
	inputs := r.buckets.addPiece(key, p)
	if full {
		inputs = append(inputs, r.buckets.cut(r.buckets.buckets[key])...)
	}
	seq := r.reserveFragments(inputs)
	r.counters.peakResident = max(r.counters.peakResident, r.resident())
	err := r.spill()
	r.bucketMu.Unlock()
	return r.dispatch(key, inputs, seq, err)
}

// Called under the bucket lock or by cutAll after the routing workers join.
func (r *reshardPlanExecutor) reserveFragments(inputs []fragmentInput) int64 {
	first := r.fragmentSeq
	r.fragmentSeq += int64(len(inputs))
	for _, input := range inputs {
		r.writer.inflight.Add(input.accounted)
	}
	return first
}

func (r *reshardPlanExecutor) dispatch(key bucketKey, inputs []fragmentInput, first int64, err error) error {
	for i, input := range inputs {
		if err == nil {
			err = r.writer.dispatch(key.vchannelOrdinal, key.partitionOrdinal, input, first+int64(i))
		} else {
			input.releaseRecords()
			r.spillMgr.Release(input.ranges())
			r.writer.inflight.Add(-input.accounted)
		}
	}
	return err
}

func (r *reshardPlanExecutor) cutAll() error {
	var err error
	for _, keyed := range r.buckets.cutAll() {
		seq := r.reserveFragments(keyed.inputs)
		err = r.dispatch(keyed.key, keyed.inputs, seq, err)
	}
	return err
}

// spill converges the bucket-resident set back under the task's whole resident
// budget by spilling the largest buckets, one at a time. It bounds only the bytes
// the buckets hold: a detached fragment is owned by its writer until the write completes.
func (r *reshardPlanExecutor) spill() error {
	if r.buckets.memBytes() <= r.memory.residentBudget {
		return nil
	}
	spilled, ranges, err := r.buckets.spillWhile(r.spillMgr, func() bool {
		return r.buckets.memBytes() > r.memory.residentBudget
	})
	r.counters.spillBytes += spilled
	r.counters.spillRanges += ranges
	return err
}

// spillByMemory runs once per source batch -- the batch cadence itself
// rate-limits the check, so no sampling timer is needed. It converges on
// REMAINING memory: while free is below the model's checkpoint floor (the
// in-flight writes' flush spike + the system-memory reserve), drain the largest
// bucket's tail into the spill manager, repeating within the same batch until
// free is back above the floor or the buckets are empty. Free memory sees what
// the static resident budget misses (concurrent tasks, V2 import, compaction, GC
// churn, cgo buffers); it can only push usage below what the budget accounts,
// never above it. See importutilv2/reshardmem.
func (r *reshardPlanExecutor) spillByMemory() error {
	if r.resident() <= 0 {
		return nil
	}
	total := int64(hardware.GetMemoryCount())
	floor := r.memory.model.CheckpointFloor(r.memory.budget, total)
	spilled, ranges, err := r.buckets.spillWhile(r.spillMgr, func() bool {
		return r.resident() > 0 && total-int64(hardware.GetUsedMemoryCount()) < floor
	})
	r.counters.spillBytes += spilled
	r.counters.spillRanges += ranges
	return err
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
