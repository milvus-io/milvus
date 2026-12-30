// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package bulkimport

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/internal/util/importutilv2/importid"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type ImportChecker interface {
	Start()
	Close()
}

// importCheckerHooks bundles the coordinator callbacks the import checker invokes,
// injected as one named unit (instead of a growing positional-arg list) so the checker
// does not depend on *Server. A nil callback disables the corresponding behavior; tests
// inject only the hooks they exercise.
type ImportCheckerHooks struct {
	// commitImport broadcasts a CommitImport WAL message. Required in production; a nil
	// value is a programming error only when reached on the auto_commit=true path.
	CommitImport func(ctx context.Context, job ImportJob) error
	// rollbackImport broadcasts a RollbackImport WAL message. nil disables GC self-heal.
	RollbackImport func(ctx context.Context, job ImportJob) error
	// getReplicationRole reports this cluster's live replication role and whether it is
	// replicating at all. A non-nil error means the role is indeterminate and the caller
	// must NOT allocate (a secondary that allocated would diverge from the primary's
	// authoritative range). nil hook is treated as "not replicating → primary" so tests
	// that inject only assignImportIDRange proceed to allocate/broadcast.
	GetReplicationRole func(ctx context.Context) (role replicateutil.Role, replicating bool, err error)
	// assignImportIDRange allocates the per-file ID ranges from the post-preimport row
	// counts and broadcasts the UpdateImport WAL message. Required in production for
	// autoID (non-backup, non-L0) imports; a nil value disables the two-phase range
	// assignment and is only valid in tests that do not exercise the PreImporting range gate.
	AssignImportIDRange func(ctx context.Context, job ImportJob, fileRows []int64) error
}

type Checker struct {
	Ctx        context.Context
	Meta       *meta.Meta
	IndexMeta  *index.IndexMeta
	alloc      allocator.Allocator
	ImportMeta ImportMeta
	Ci         compaction.CompactionInspector
	handler    meta.Handler
	Cluster    session.Cluster
	Scheduler  task.GlobalScheduler

	Hooks ImportCheckerHooks

	closeOnce sync.Once
	closeChan chan struct{}

	// Preparation owns no worker tasks until its complete plan is durable.
	// Bound source I/O separately from the state-machine loop and stop all
	// attempts before releasing this checker on leadership loss/shutdown.
	prepareMu     sync.Mutex
	preparing     map[int64]context.CancelFunc
	prepareWG     sync.WaitGroup
	prepareClosed bool
}

func NewImportChecker(ctx context.Context,
	mt *meta.Meta,
	indexMeta *index.IndexMeta,
	alloc allocator.Allocator,
	importMeta ImportMeta,
	ci compaction.CompactionInspector,
	handler meta.Handler,
	cluster session.Cluster,
	scheduler task.GlobalScheduler,
	hooks ImportCheckerHooks,
) ImportChecker {
	return &Checker{
		Ctx:        ctx,
		Meta:       mt,
		IndexMeta:  indexMeta,
		alloc:      alloc,
		ImportMeta: importMeta,
		Ci:         ci,
		handler:    handler,
		Cluster:    cluster,
		Scheduler:  scheduler,
		Hooks:      hooks,
		closeChan:  make(chan struct{}),
	}
}

// Start runs the checker loops until Close. The state-machine loop and the
// timeout/GC loop deliberately run on separate goroutines: checkGC's rollback
// broadcast can park on the ctx-insensitive resource-key lock (see checkGC), and
// isolating it guarantees the state machine keeps making progress no matter how
// long GC blocks. All state shared by the two loops lives behind importMeta's
// mutex (which already serves concurrent RPC and ack-callback goroutines), and
// UpdateJob refuses transitions out of Completed/Failed, so the loops cannot
// resurrect or regress each other's terminal states.
func (c *Checker) Start() {
	mlog.Info(c.Ctx, "start import checker")
	go c.runGCLoop()
	c.runStateMachineLoop()
}

func (c *Checker) runStateMachineLoop() {
	ticker := time.NewTicker(Params.DataCoordCfg.ImportCheckIntervalHigh.GetAsDuration(time.Second)) // 2s
	defer ticker.Stop()
	for {
		select {
		case <-c.closeChan:
			mlog.Info(c.Ctx, "import checker state-machine loop exited")
			return
		case <-ticker.C:
			c.cancelInactiveSnapshotPreparations()
			jobs := c.ImportMeta.GetJobBy(c.Ctx,
				WithJobVersions(internalpb.ImportVersion_ImportVersionV2),
				WithoutJobStates(internalpb.ImportJobState_Completed))
			// Advance active jobs before any pending job probes remote storage.
			var pending []ImportJob
			for _, job := range jobs {
				if !funcutil.SliceSetEqual[string](job.GetVchannels(), job.GetReadyVchannels()) {
					// wait for all channels to send signals
					mlog.Info(c.Ctx, "waiting for all channels to send signals",
						mlog.Strings("vchannels", job.GetVchannels()),
						mlog.Strings("readyVchannels", job.GetReadyVchannels()),
						mlog.FieldJobID(job.GetJobID()))
					continue
				}
				switch job.GetState() {
				case internalpb.ImportJobState_Pending:
					pending = append(pending, job)
				case internalpb.ImportJobState_PreImporting:
					c.CheckPreImportingJob(job)
				case internalpb.ImportJobState_AssigningIDRange:
					c.CheckAssigningIDRangeJob(job)
				case internalpb.ImportJobState_Importing:
					c.CheckImportingJob(job)
				case internalpb.ImportJobState_Sorting:
					c.CheckSortingJob(job)
				case internalpb.ImportJobState_IndexBuilding:
					c.CheckIndexBuildingJob(job)
				case internalpb.ImportJobState_Uncommitted:
					c.CheckUncommittedJob(job)
				case internalpb.ImportJobState_Committing:
					c.CheckCommittingJob(job)
				case internalpb.ImportJobState_Failed:
					c.CheckFailedJob(job)
				}
			}
			// All pending jobs share one best-effort sizing deadline. State
			// transitions continue even when the sizing budget is exhausted.
			sizingCtx, cancel := context.WithTimeout(c.Ctx, Params.DataCoordCfg.ImportCheckIntervalHigh.GetAsDuration(time.Second))
			for _, job := range pending {
				c.CheckPendingJob(sizingCtx, job)
			}
			cancel()
		}
	}
}

func (c *Checker) runGCLoop() {
	ticker := time.NewTicker(Params.DataCoordCfg.ImportCheckIntervalLow.GetAsDuration(time.Second)) // 2min
	defer ticker.Stop()
	for {
		select {
		case <-c.closeChan:
			mlog.Info(c.Ctx, "import checker gc loop exited")
			return
		case <-ticker.C:
			jobs := c.ImportMeta.GetJobBy(c.Ctx, WithJobVersions(internalpb.ImportVersion_ImportVersionV2))
			for _, job := range jobs {
				c.TryTimeoutJob(job)
				c.CheckGC(job)
			}
			jobsByColl := lo.GroupBy(jobs, func(job ImportJob) int64 {
				return job.GetCollectionID()
			})
			for collID, collJobs := range jobsByColl {
				c.CheckCollection(collID, collJobs)
			}
			c.LogJobStats(jobs)
			c.LogTaskStats()
		}
	}
}

func (c *Checker) Close() {
	c.closeOnce.Do(func() {
		c.prepareMu.Lock()
		c.prepareClosed = true
		for _, cancel := range c.preparing {
			cancel()
		}
		close(c.closeChan)
		c.prepareMu.Unlock()
		c.prepareWG.Wait()
	})
}

// LogJobStats reports the V1 job counts by state. The checker loads only V1
// jobs (see WithJobVersions), so it only sets the V1 gauge; the V3 checker
// reports V3.
func (c *Checker) LogJobStats(jobs []ImportJob) {
	stateNum := make(map[string]int)
	byState := lo.GroupBy(jobs, func(job ImportJob) string { return job.GetState().String() })
	for state := range internalpb.ImportJobState_value {
		if state == internalpb.ImportJobState_None.String() {
			continue
		}
		num := len(byState[state])
		stateNum[state] = num
		metrics.ImportJobs.WithLabelValues(state, internalpb.ImportVersion_ImportVersionV2.String()).Set(float64(num))
	}
	mlog.Info(c.Ctx, "import job stats", mlog.Any("stateNum", stateNum))
}

func (c *Checker) LogTaskStats() {
	logFunc := func(tasks []ImportTask, taskType TaskType) {
		byState := lo.GroupBy(tasks, func(t ImportTask) datapb.ImportTaskStateV2 {
			return t.GetState()
		})
		pending := len(byState[datapb.ImportTaskStateV2_Pending])
		inProgress := len(byState[datapb.ImportTaskStateV2_InProgress])
		completed := len(byState[datapb.ImportTaskStateV2_Completed])
		failed := len(byState[datapb.ImportTaskStateV2_Failed])
		mlog.Info(c.Ctx, "import task stats", mlog.String("type", taskType.String()),
			mlog.Int("pending", pending), mlog.Int("inProgress", inProgress),
			mlog.Int("completed", completed), mlog.Int("failed", failed))
		metrics.ImportTasks.WithLabelValues(taskType.String(), datapb.ImportTaskStateV2_Pending.String()).Set(float64(pending))
		metrics.ImportTasks.WithLabelValues(taskType.String(), datapb.ImportTaskStateV2_InProgress.String()).Set(float64(inProgress))
		metrics.ImportTasks.WithLabelValues(taskType.String(), datapb.ImportTaskStateV2_Completed.String()).Set(float64(completed))
		metrics.ImportTasks.WithLabelValues(taskType.String(), datapb.ImportTaskStateV2_Failed.String()).Set(float64(failed))
	}
	tasks := c.ImportMeta.GetTaskBy(c.Ctx, WithType(PreImportTaskType))
	logFunc(tasks, PreImportTaskType)
	tasks = c.ImportMeta.GetTaskBy(c.Ctx, WithType(ImportTaskType))
	logFunc(tasks, ImportTaskType)
}

func (c *Checker) getLackFilesForPreImports(job ImportJob) []*internalpb.ImportFile {
	lacks := lo.KeyBy(job.GetFiles(), func(file *internalpb.ImportFile) int64 {
		return file.GetId()
	})
	exists := c.ImportMeta.GetTaskByJob(c.Ctx, job.GetJobID(), WithType(PreImportTaskType))
	for _, task := range exists {
		for _, file := range task.GetFileStats() {
			delete(lacks, file.GetImportFile().GetId())
		}
	}
	return lo.Values(lacks)
}

func (c *Checker) getLackFilesForImports(job ImportJob) []*datapb.ImportFileStats {
	preimports := c.ImportMeta.GetTaskByJob(c.Ctx, job.GetJobID(), WithType(PreImportTaskType))
	lacks := make(map[int64]*datapb.ImportFileStats, 0)
	for _, t := range preimports {
		for _, stat := range t.GetFileStats() {
			lacks[stat.GetImportFile().GetId()] = stat
		}
	}
	exists := c.ImportMeta.GetTaskByJob(c.Ctx, job.GetJobID(), WithType(ImportTaskType))
	for _, task := range exists {
		for _, file := range task.GetFileStats() {
			delete(lacks, file.GetImportFile().GetId())
		}
	}
	return lo.Values(lacks)
}

func (c *Checker) CheckPendingJob(sizingCtx context.Context, job ImportJob) {
	if importutilv2.IsSnapshotPreparation(job.GetFiles()) {
		c.scheduleSnapshotPreparation(job)
		return
	}
	log := mlog.With(mlog.FieldJobID(job.GetJobID()))
	lacks := c.getLackFilesForPreImports(job)
	if len(lacks) == 0 {
		return
	}
	fileGroups := groupPreImportFiles(lacks, Params.DataCoordCfg.FilesPerPreImportTask.GetAsInt())

	fileSizes := preImportFileSizes(sizingCtx, c.Meta, job, lacks)
	newTasks, err := NewPreImportTasks(fileGroups, job, c.alloc, c.ImportMeta, GetSegmentMaxSize(job, c.IndexMeta), fileSizes)
	if err != nil {
		log.Warn(c.Ctx, "new preimport tasks failed", mlog.Err(err))
		return
	}
	for _, t := range newTasks {
		err = c.ImportMeta.AddTask(c.Ctx, t)
		if err != nil {
			log.Warn(c.Ctx, "add preimport task failed", WrapTaskLog(t, mlog.Err(err))...)
			return
		}
		log.Info(c.Ctx, "add new preimport task", WrapTaskLog(t, mlog.Any("fileStats", t.GetFileStats()))...)
	}

	err = c.ImportMeta.UpdateJob(c.Ctx, job.GetJobID(), UpdateJobState(internalpb.ImportJobState_PreImporting))
	if err != nil {
		log.Warn(c.Ctx, "failed to update job state to PreImporting", mlog.Err(err))
		return
	}
	pendingDuration := job.StageElapsed()
	metrics.ImportJobLatency.WithLabelValues(metrics.ImportStagePending, job.GetVersion().String()).Observe(float64(pendingDuration.Milliseconds()))
	log.Info(c.Ctx, "import job start to execute", mlog.Duration("jobTimeCost/pending", pendingDuration))
}

// checkPreImportingJob handles the preimport phase: it waits for every PreImport task to
// complete, then decides how the job leaves the phase. A ranged job (resolvable primary key,
// not backup/L0) parks in AssigningIDRange, where the primary broadcasts — and a secondary
// waits for — the UpdateImport message. Every other job goes straight to Import-task
// creation. The transition is symmetric across clusters, so the arrival order of "all
// preimport completed" and "ranges applied" does not matter.
func (c *Checker) CheckPreImportingJob(job ImportJob) {
	log := mlog.With(mlog.FieldJobID(job.GetJobID()))
	preimports := c.ImportMeta.GetTaskByJob(c.Ctx, job.GetJobID(), WithType(PreImportTaskType))
	if !lo.EveryBy(preimports, func(t ImportTask) bool {
		// Preimport tasks are not fully completed, thus generating imports should not be triggered.
		return t.GetState() == datapb.ImportTaskStateV2_Completed
	}) {
		return
	}

	updateJobState := func(state internalpb.ImportJobState, actions ...UpdateJobAction) {
		actions = append(actions, UpdateJobState(state))
		err := c.ImportMeta.UpdateJob(c.Ctx, job.GetJobID(), actions...)
		if err != nil {
			log.Warn(c.Ctx, "failed to update job state to Importing", mlog.Err(err))
			return
		}
		preImportDuration := job.StageElapsed()
		metrics.ImportJobLatency.WithLabelValues(metrics.ImportStagePreImport, job.GetVersion().String()).Observe(float64(preImportDuration.Milliseconds()))
		log.Info(c.Ctx, "import job preimport done", mlog.String("state", state.String()), mlog.Duration("jobTimeCost/preimport", preImportDuration))
	}

	if NeedsIDRanges(job) && !JobIDRangesSet(job) {
		updateJobState(internalpb.ImportJobState_AssigningIDRange)
		return
	}

	c.createImportTasks(job, preimports, updateJobState)
}

// checkAssigningIDRangeJob is the wait state for the per-file ID ranges. The job completed
// preimport and is parked here: the primary allocates the ranges and broadcasts the
// UpdateImport message (ensureIDRanges), a secondary waits for the replicated copy, and the
// ack callback applies the ranges to the job meta. Once the ranges are present the job runs
// the shared Import-task tail. Preimport is deliberately NOT re-checked here — entering the
// state already implies it completed, both on the PreImporting transition and on restart
// recovery — and the timeout/abort handling is tryTimeoutJob's job, not this handler's.
func (c *Checker) CheckAssigningIDRangeJob(job ImportJob) {
	preimports := c.ImportMeta.GetTaskByJob(c.Ctx, job.GetJobID(), WithType(PreImportTaskType))
	if !JobIDRangesSet(job) {
		c.ensureIDRanges(job, preimports)
		return
	}

	// Ranges applied: run the shared tail. This transition only advances the TimeRecorder
	// past the wait — it must NOT emit another PreImport stage metric, that span already ended
	// at the PreImporting → AssigningIDRange transition.
	log := mlog.With(mlog.FieldJobID(job.GetJobID()))
	updateJobState := func(state internalpb.ImportJobState, actions ...UpdateJobAction) {
		actions = append(actions, UpdateJobState(state))
		err := c.ImportMeta.UpdateJob(c.Ctx, job.GetJobID(), actions...)
		if err != nil {
			log.Warn(c.Ctx, "failed to update job state to Importing", mlog.Err(err))
			return
		}
		waitDuration := job.StageElapsed()
		log.Info(c.Ctx, "import job id range assigned", mlog.String("state", state.String()), mlog.Duration("jobTimeCost/assigningIDRange", waitDuration))
	}
	c.createImportTasks(job, preimports, updateJobState)
}

// createImportTasks is the shared tail both preimport-complete states run once the job's
// per-file ID ranges are present (or not needed): the cross-cluster divergence check, the
// zero-rows exit, then the disk-quota/regroup/NewImportTasks step into Importing. The caller
// supplies updateJobState so each entry state closes its own stage span (PreImport for
// PreImporting, the range wait for AssigningIDRange).
func (c *Checker) createImportTasks(job ImportJob, preimports []ImportTask, updateJobState func(state internalpb.ImportJobState, actions ...UpdateJobAction)) {
	log := mlog.With(mlog.FieldJobID(job.GetJobID()))

	// Divergence check: for every ranged file the local preimport count must equal the size
	// of the range the primary allocated. A mismatch means the same file holds different rows
	// on the two clusters — the precondition CDC import already requires operators to
	// guarantee — so fail loudly with both numbers. It runs before the zero-rows exit and
	// before any Import task (hence any segment) exists, so a cluster that counted a
	// different number of rows fails instead of committing an empty or partial import. Files
	// without a range (backup/L0, or a legacy job) have nothing to compare against.
	if NeedsIDRanges(job) {
		expectedByFile := lo.SliceToMap(
			lo.Filter(job.GetFiles(), func(f *internalpb.ImportFile, _ int) bool { return f.GetIdRange() != nil }),
			func(f *internalpb.ImportFile) (int64, int64) {
				r := f.GetIdRange()
				return f.GetId(), r.GetEnd() - r.GetBegin()
			})
		stats := lo.FlatMap(preimports, func(t ImportTask, _ int) []*datapb.ImportFileStats {
			return t.GetFileStats()
		})
		if stat, divergent := lo.Find(stats, func(s *datapb.ImportFileStats) bool {
			expected, ranged := expectedByFile[s.GetImportFile().GetId()]
			return ranged && s.GetTotalRows() != expected
		}); divergent {
			fileID := stat.GetImportFile().GetId()
			localRows, reservedRows := stat.GetTotalRows(), expectedByFile[fileID]
			log.Warn(c.Ctx, "UpdateImport divergence: local row count differs from the reserved range size; failing import — files must be identical across clusters",
				mlog.Int64("fileID", fileID), mlog.Int64("localRows", localRows), mlog.Int64("reservedRows", reservedRows))
			updateJobState(internalpb.ImportJobState_Failed, UpdateJobReason(fmt.Sprintf(
				"import file %d local row count %d does not match the reserved ID range size %d (cross-cluster file divergence)",
				fileID, localRows, reservedRows)))
			return
		}
	}

	// Zero-rows exit: nothing to read, no Import task and no cursor is needed. It runs after
	// the divergence check, so a locally empty side still has to match the peer's ranges
	// before it may commit as empty.
	totalRows := lo.SumBy(lo.FlatMap(preimports, func(t ImportTask, _ int) []*datapb.ImportFileStats {
		return t.GetFileStats()
	}), func(stat *datapb.ImportFileStats) int64 {
		return stat.GetTotalRows()
	})
	if totalRows == 0 {
		if job.GetAutoCommit() {
			log.Info(c.Ctx, "no data to import, auto_commit=true, transitioning directly to Completed")
			updateJobState(internalpb.ImportJobState_Completed,
				UpdateJobCompleteTime(time.Now().Format(time.RFC3339)))
		} else {
			log.Info(c.Ctx, "no data to import, auto_commit=false, transitioning to Uncommitted")
			updateJobState(internalpb.ImportJobState_Uncommitted)
		}
		return
	}

	lacks := c.getLackFilesForImports(job)
	if len(lacks) == 0 {
		return
	}

	// Stamp the authoritative per-file ranges onto the task fileStats about to be regrouped
	// into Import tasks, so they persist inside ImportTaskV2 meta and flow through
	// AssembleImportRequest into the datanode's per-file ID range.
	c.stampIDRangesOntoStats(job, lacks)

	requestSize, err := CheckDiskQuota(c.Ctx, job, c.Meta, c.ImportMeta)
	if err != nil {
		log.Warn(c.Ctx, "import failed, disk quota exceeded", mlog.Err(err))
		updateJobState(internalpb.ImportJobState_Failed, UpdateJobReason(err.Error()))
		return
	}

	segmentMaxSize := int(CapSegmentMaxSizeByRows(job, GetSegmentMaxSize(job, c.IndexMeta),
		lo.SumBy(lacks, func(stat *datapb.ImportFileStats) int64 { return stat.GetTotalMemorySize() }),
		lo.SumBy(lacks, func(stat *datapb.ImportFileStats) int64 { return stat.GetTotalRows() })))
	groups := RegroupImportFiles(job, lacks, segmentMaxSize)
	newTasks, err := NewImportTasks(groups, job, c.alloc, c.Meta, c.ImportMeta, segmentMaxSize)
	if err != nil {
		log.Warn(c.Ctx, "new import tasks failed", mlog.Err(err))
		return
	}
	for _, t := range newTasks {
		if err := c.ImportMeta.AddTask(c.Ctx, t); err != nil {
			log.Warn(c.Ctx, "add new import task failed", WrapTaskLog(t, mlog.Err(err))...)
			updateJobState(internalpb.ImportJobState_Failed, UpdateJobReason(err.Error()))
			return
		}
		log.Info(c.Ctx, "add new import task", WrapTaskLog(t, mlog.Any("fileStats", t.GetFileStats()))...)
	}

	updateJobState(internalpb.ImportJobState_Importing, UpdateRequestedDiskSize(requestSize))
}

// needsIDRanges reports whether the job requires per-file ID ranges: it has a resolvable
// primary key and is neither a backup (which keeps embedded PK/RowID/ts) nor an L0 import
// (which carries no PK/RowID). The range supplies the primary key on autoID collections
// and the RowID on explicit-PK ones, so the datanode's PK/RowID stay deterministic across
// clusters and the task-level IDRange is only consumed by binlog logIDs. A schema without
// a resolvable primary key is left to normal validation (no ranges).
//
// The whole two-phase path is version-gated behind ImportEnableIDRangeMsg. While the
// gate reads false (the default "auto" resolves to "false" until the MixCoord confirmator
// flips it after every node, streaming nodes included, reaches the gate version), this
// returns false so the job never enters AssigningIDRange and never broadcasts the new
// UpdateImport V2 message. That is what keeps an older streaming node's flusher from
// panicking on a message type it does not know during a rolling upgrade; the legacy
// local-allocator path takes over instead.
//
// A package function, not a checker method: the UpdateImport ack callback needs the same
// condition to reject a range message for a job that carries none.
func NeedsIDRanges(job ImportJob) bool {
	// A V3 job always needs (and always allocates) exact ranges: enableImportV3
	// already guarantees the cluster understands the UpdateImport message, and V3
	// has no local-allocator fallback. The V2 path keeps the version gate.
	switch job.GetVersion() {
	case internalpb.ImportVersion_ImportVersionV2:
		return idRangeMsgEnabled() && importid.NeedsFileIDRanges(job.GetSchema(), job.GetOptions())
	case internalpb.ImportVersion_ImportVersionV3:
		return importid.NeedsFileIDRanges(job.GetSchema(), job.GetOptions())
	default:
		mlog.Error(context.TODO(), "unknown import job version", mlog.Int32("version", int32(job.GetVersion())))
		return importid.NeedsFileIDRanges(job.GetSchema(), job.GetOptions())
	}
}

// idRangeMsgEnabled reports whether the two-phase per-file ID range path is active. It is
// version-gated (see ImportEnableIDRangeMsg): the effective value is the legacy behavior
// ("false") until the MixCoord version-gate confirmator observes every online node at or
// above the gate version and flips the config to "true". Reads the resolved value, so an
// explicit "true"/"false" and the embed-etcd single-process shortcut are all honored.
func idRangeMsgEnabled() bool {
	return Params.DataCoordCfg.ImportEnableIDRangeMsg.GetAsBool()
}

// jobIDRangesSet reports whether every job file has a non-nil reserved ID range. It is a
// nil check, NOT End>Begin: a zero-row file legitimately carries an empty (Begin==End)
// range that still counts as set.
func JobIDRangesSet(job ImportJob) bool {
	return lo.EveryBy(job.GetFiles(), func(f *internalpb.ImportFile) bool {
		return f.GetIdRange() != nil
	})
}

// ensureIDRanges triggers (primary / non-replicating cluster) or waits for (secondary) the
// UpdateImport broadcast that populates the job's per-file ID ranges. Called from the
// AssigningIDRange state when the ranges are unset; the job stays in AssigningIDRange
// either way, bounded by its timeoutTs.
func (c *Checker) ensureIDRanges(job ImportJob, preimports []ImportTask) {
	log := mlog.With(mlog.FieldJobID(job.GetJobID()))

	// Bound the WAL append / ack wait of the broadcast, so a stalled WAL or unavailable
	// streamingnode becomes a transient status instead of parking the state-machine loop
	// under the server-lifetime c.Ctx (same pattern as checkGC).
	//
	// This does NOT bound the resource-key acquire: the lock is ctx-insensitive (same as
	// checkGC), so a wait behind a pending broadcast on the same collection ends only when
	// that broadcast's ack callback runs (MarkAckCallbackDone releases the lock), and it parks
	// this single state-machine goroutine meanwhile. A timeout is just another transient
	// status → retry next tick.
	ctx, cancel := context.WithTimeout(c.Ctx, 10*time.Second)
	defer cancel()

	// Decide the replication role. A nil hook means the feature is disabled (tests): treat
	// as a non-replicating primary and proceed to allocate/broadcast. An indeterminate
	// (error) role must NOT allocate — a secondary that allocated would diverge from the
	// primary's authoritative range — so wait and retry next tick.
	var role replicateutil.Role
	replicating := false
	if c.Hooks.GetReplicationRole != nil {
		r, rep, err := c.Hooks.GetReplicationRole(ctx)
		if err != nil {
			log.Warn(ctx, "cannot determine replication role before UpdateImport broadcast, will retry next tick", mlog.Err(err))
			return
		}
		role, replicating = r, rep
	}

	if replicating && role == replicateutil.RoleSecondary {
		// Secondary: the primary broadcasts UpdateImport and it is replicated here; that
		// ack callback applies the ranges. Do NOT allocate locally (it would diverge from
		// the primary's authoritative range). Debug, not Info: this repeats every ~2s tick.
		log.Debug(ctx, "waiting for replicated UpdateImport")
		return
	}

	if c.Hooks.AssignImportIDRange == nil {
		log.Error(ctx, "assignImportIDRange hook is nil but autoID import requires ID ranges; this is a programming error")
		return
	}

	// Build the per-file row counts, aligned with job.GetFiles() order, from the
	// completed preimport stats. A missing stat is an internal error (preimport is fully
	// completed before the gate); retry next tick.
	fileRows, ok := c.preimportFileRows(job, preimports)
	if !ok {
		return
	}

	log.Info(ctx, "triggering UpdateImport broadcast",
		mlog.Int("fileCount", len(job.GetFiles())), mlog.Int64("totalRows", lo.Sum(fileRows)))

	if err := c.Hooks.AssignImportIDRange(ctx, job, fileRows); err != nil {
		if errors.Is(err, broadcaster.ErrNotPrimary) {
			// Stale role during switchover: this cluster thought it was primary but the
			// broadcaster rejected the append. Treat as "wait" — the real primary broadcasts
			// the authoritative range and it is replicated here. Retry next tick.
			log.Info(ctx, "role flipped to standby while importing, waiting for replicated UpdateImport")
		} else if merr.GetErrorType(err) == merr.InputError {
			// Permanent: the request content itself cannot be ranged (a single file holding
			// more than one allocation batch, or a negative count). No retry changes that, so
			// fail the job now and keep the precise reason (e.g. "split the file") instead of
			// retrying every tick until tryTimeoutJob replaces it with a generic timeout.
			// Allocator and WAL failures stay retriable in the branch below.
			if updateErr := c.ImportMeta.UpdateJob(ctx, job.GetJobID(),
				UpdateJobState(internalpb.ImportJobState_Failed), UpdateJobReason(err.Error())); updateErr != nil {
				log.Warn(ctx, "failed to mark import job failed after a non-retriable range allocation error", mlog.Err(updateErr))
			}
		} else {
			log.Warn(ctx, "UpdateImport broadcast failed, will retry next tick", mlog.Err(err))
		}
		return
	}
}

// preimportFileRows returns the per-file row counts aligned with job.GetFiles() order,
// summed from the completed preimport task stats by fileID. A file with no stat is an
// internal error — preimport is fully completed before the gate — and ok=false tells the
// caller to retry next tick.
func (c *Checker) preimportFileRows(job ImportJob, preimports []ImportTask) ([]int64, bool) {
	log := mlog.With(mlog.FieldJobID(job.GetJobID()))
	rowsByFile := make(map[int64]int64)
	for _, t := range preimports {
		for _, stat := range t.GetFileStats() {
			rowsByFile[stat.GetImportFile().GetId()] += stat.GetTotalRows()
		}
	}
	files := job.GetFiles()
	if f, missing := lo.Find(files, func(f *internalpb.ImportFile) bool {
		_, ok := rowsByFile[f.GetId()]
		return !ok
	}); missing {
		log.Warn(c.Ctx, "preimport stats missing for an import file, will retry next tick", mlog.Int64("fileID", f.GetId()))
		return nil, false
	}
	return lo.Map(files, func(f *internalpb.ImportFile, _ int) int64 {
		return rowsByFile[f.GetId()]
	}), true
}

// stampIDRangesOntoStats copies the job's authoritative per-file ID ranges onto the task
// fileStats (by fileID) so they persist into ImportTaskV2 meta and flow through
// AssembleImportRequest. An already-equal range is left untouched (idempotent).
func (c *Checker) stampIDRangesOntoStats(job ImportJob, lacks []*datapb.ImportFileStats) {
	rangeByFile := lo.SliceToMap(
		lo.Filter(job.GetFiles(), func(f *internalpb.ImportFile, _ int) bool { return f.GetIdRange() != nil }),
		func(f *internalpb.ImportFile) (int64, *commonpb.IDRange) {
			return f.GetId(), f.GetIdRange()
		})
	for _, stat := range lacks {
		importFile := stat.GetImportFile()
		if importFile == nil {
			continue
		}
		r, ok := rangeByFile[importFile.GetId()]
		if !ok {
			continue
		}
		cur := importFile.GetIdRange()
		if cur.GetBegin() == r.GetBegin() && cur.GetEnd() == r.GetEnd() {
			continue
		}
		importFile.IdRange = r
	}
}

func (c *Checker) CheckImportingJob(job ImportJob) {
	log := mlog.With(mlog.FieldJobID(job.GetJobID()))
	tasks := c.ImportMeta.GetTaskByJob(c.Ctx, job.GetJobID(), WithType(ImportTaskType), WithRequestSource())
	for _, t := range tasks {
		if t.GetState() != datapb.ImportTaskStateV2_Completed {
			return
		}
	}
	// Settle the job's outputs before any later stage reads them.
	unused, err := unusedImportSegments(c.Ctx, c.Meta, tasks)
	if err != nil {
		log.Warn(c.Ctx, "import tasks completed with an inconsistent segment", mlog.Err(err))
		if updateErr := c.ImportMeta.UpdateJob(c.Ctx, job.GetJobID(),
			UpdateJobState(internalpb.ImportJobState_Failed), UpdateJobReason(err.Error())); updateErr != nil {
			log.Warn(c.Ctx, "failed to update job state to Failed", mlog.Err(updateErr))
		}
		return
	}
	if len(unused) > 0 {
		operators := lo.Map(unused, func(id int64, _ int) meta.UpdateOperator {
			return meta.UpdateStatusOperator(id, commonpb.SegmentState_Dropped)
		})
		if err := c.Meta.UpdateSegmentsInfo(c.Ctx, operators...); err != nil {
			log.Warn(c.Ctx, "failed to drop unused import segments, will retry", mlog.Int64s("segmentIDs", unused), mlog.Err(err))
			return
		}
		log.Info(c.Ctx, "dropped import segments that received no data", mlog.Int64s("segmentIDs", unused))
	}
	snapshot := ComputeLogicalWriteBytes(job, tasks)
	err = c.ImportMeta.UpdateJob(c.Ctx, job.GetJobID(), snapshot.apply, UpdateJobState(internalpb.ImportJobState_Sorting))
	if err != nil {
		log.Warn(c.Ctx, "failed to update job state to Sorting", mlog.Err(err))
		return
	}
	snapshot.observe(c.Ctx, job)
	importDuration := job.StageElapsed()
	metrics.ImportJobLatency.WithLabelValues(metrics.ImportStageImport, job.GetVersion().String()).Observe(float64(importDuration.Milliseconds()))
	log.Info(c.Ctx, "import job import done", mlog.Duration("jobTimeCost/import", importDuration))
}

// unusedImportSegments returns the segments that the given completed import
// tasks reserved but never wrote.
//
// DataCoord reserves the segments of a task before the DataNode knows how the
// rows spread over them, so a task may leave some of them without data. A
// reserved segment is created in the Importing state and becomes Flushed only
// when DataCoord accepts the result the DataNode reports for it, which happens
// before the task is marked Completed. Completed is final for a task. A
// segment of a completed task that is still Importing therefore has no
// accepted result and will never get one.
//
// Such a segment must also hold no rows: the row count of an Importing segment
// is the progress the DataNode reported for it, and it is cleared when the
// task is retried. A segment that reported rows but was never accepted means
// the result of the task does not cover the data it wrote, so an error is
// returned instead of dropping it.
//
// Only the tasks passed in are examined, the same ones the caller found
// completed. Segments in any other state are left alone, including Flushed L0
// segments, which carry deletes and no rows.
func unusedImportSegments(ctx context.Context, mt *meta.Meta, tasks []ImportTask) ([]int64, error) {
	var unused []int64
	for _, t := range tasks {
		task, ok := t.(*Task)
		if !ok {
			continue
		}
		for _, id := range task.GetSegmentIDs() {
			segment := mt.GetSegment(ctx, id)
			if segment == nil || segment.GetState() != commonpb.SegmentState_Importing {
				continue
			}
			if rows := segment.GetNumOfRows(); rows > 0 {
				return nil, merr.WrapErrImportSysFailedMsg(
					"segment %d of completed import task %d reported %d rows but its result was not accepted",
					id, task.GetTaskID(), rows)
			}
			unused = append(unused, id)
		}
	}
	return unused, nil
}

func (c *Checker) CheckSortingJob(job ImportJob) {
	log := mlog.With(mlog.FieldJobID(job.GetJobID()))
	updateJobState := func(state internalpb.ImportJobState, reason string) {
		err := c.ImportMeta.UpdateJob(c.Ctx, job.GetJobID(), UpdateJobState(state), UpdateJobReason(reason))
		if err != nil {
			log.Warn(c.Ctx, "failed to update job state", mlog.Err(err))
			return
		}
		statsDuration := job.StageElapsed()
		metrics.ImportJobLatency.WithLabelValues(metrics.ImportStageStats, job.GetVersion().String()).Observe(float64(statsDuration.Milliseconds()))
		log.Info(c.Ctx, "import job stats done", mlog.String("state", state.String()), mlog.Duration("jobTimeCost/stats", statsDuration))
	}

	// Skip stats stage if not enable stats or is l0 import.
	if !meta.EnableSortCompaction() ||
		importutilv2.IsL0Import(job.GetOptions()) {
		updateJobState(internalpb.ImportJobState_IndexBuilding, "")
		return
	}

	if !c.Meta.GetCollection(job.GetCollectionID()).IsCreated() {
		c.CheckCollection(job.GetCollectionID(), []ImportJob{job})
		return
	}

	// Check and trigger stats tasks.
	var (
		taskCnt = 0
		doneCnt = 0
	)
	tasks := c.ImportMeta.GetTaskByJob(c.Ctx, job.GetJobID(), WithType(ImportTaskType))
	for _, importTask := range tasks {
		task := importTask.(*Task)
		originSegmentIDs := task.GetSegmentIDs()
		sortSegmentIDs := task.GetSortedSegmentIDs()
		taskCnt += len(originSegmentIDs)
		for i, originSegmentID := range originSegmentIDs {
			logger := mlog.With(WrapTaskLog(task, mlog.Int64("origin", originSegmentID), mlog.Int64("target", sortSegmentIDs[i]))...)
			originSegment := c.Meta.GetHealthySegment(c.Ctx, originSegmentID)
			targetSegment := c.Meta.GetHealthySegment(c.Ctx, sortSegmentIDs[i])
			if originSegment == nil {
				// import zero num rows segment
				doneCnt++
				continue
			}
			if targetSegment != nil {
				// sort compaction is already done
				doneCnt++
				continue
			}
			// if not compacting, trigger sort compaction task
			isCompacting := c.Meta.IsSegmentCompacting(originSegmentID)
			if !isCompacting {
				compactionTask, err := createSortCompactionTask(c.Ctx, task, originSegment, sortSegmentIDs[i], c.Meta, c.IndexMeta, c.handler, c.alloc)
				if err != nil {
					logger.Warn(c.Ctx, "create sort compaction task failed", mlog.Err(err))
					continue
				}
				if compactionTask == nil {
					logger.Info(c.Ctx, "maybe it no need to create sort compaction task")
					doneCnt++
					continue
				}
				err = c.Ci.EnqueueCompaction(compactionTask)
				if err != nil {
					logger.Warn(c.Ctx, "sort compaction task enqueue failed", mlog.Err(err))
					continue
				}
				logger.Info(c.Ctx, "create sort compaction task and enqueue success")
			}
		}
	}

	// All segments are stats-ed. Update job state to `IndexBuilding`.
	if taskCnt == doneCnt {
		updateJobState(internalpb.ImportJobState_IndexBuilding, "")
	}
}

func (c *Checker) CheckIndexBuildingJob(job ImportJob) {
	log := mlog.With(mlog.FieldJobID(job.GetJobID()))
	tasks := c.ImportMeta.GetTaskByJob(c.Ctx, job.GetJobID(), WithType(ImportTaskType))
	originSegmentIDs := lo.FlatMap(tasks, func(t ImportTask, _ int) []int64 {
		return t.(*Task).GetSegmentIDs()
	})
	statsSegmentIDs := lo.FlatMap(tasks, func(t ImportTask, _ int) []int64 {
		return t.(*Task).GetSortedSegmentIDs()
	})

	targetSegmentIDs := statsSegmentIDs
	if !meta.EnableSortCompaction() {
		targetSegmentIDs = originSegmentIDs
	}

	healthySegments := c.Meta.GetSegments(targetSegmentIDs, meta.IsSegmentHealthy)
	unindexed := c.IndexMeta.GetUnindexedSegments(job.GetCollectionID(), healthySegments)
	isL0Import := importutilv2.IsL0Import(job.GetOptions())
	if len(unindexed) > 0 && !isL0Import {
		// Segments that already have index tasks only need time to finish.
		meta.NotifySegmentIndexBuild(c.IndexMeta.GetUnIndexedSegmentIDsForIndexTask(job.GetCollectionID(), unindexed).Collect()...)
	}
	if Params.DataCoordCfg.WaitForIndex.GetAsBool() && len(unindexed) > 0 && !isL0Import {
		log.Debug(c.Ctx, "waiting for import segments building index...", mlog.Int64s("unindexed", unindexed))
		return
	}
	buildIndexDuration := job.StageElapsed()
	metrics.ImportJobLatency.WithLabelValues(metrics.ImportStageBuildIndex, job.GetVersion().String()).Observe(float64(buildIndexDuration.Milliseconds()))
	log.Info(c.Ctx, "import job build index done", mlog.Duration("jobTimeCost/buildIndex", buildIndexDuration))

	// Both auto-commit and explicit commit use the CommitImport broadcast
	// callback to publish segment visibility and complete the job. Until then
	// imported segments remain invisible in Uncommitted.
	err := c.ImportMeta.UpdateJob(c.Ctx, job.GetJobID(), UpdateJobState(internalpb.ImportJobState_Uncommitted))
	if err != nil {
		log.Warn(c.Ctx, "failed to update job state to Uncommitted", mlog.Err(err))
		return
	}
	LogResultSegmentsInfo(job.GetJobID(), c.Meta, targetSegmentIDs)
	log.Info(c.Ctx, "import job indexes built, transitioned to Uncommitted",
		mlog.Bool("autoCommit", job.GetAutoCommit()))
}

// checkUncommittedJob handles jobs in the Uncommitted state.
// If auto_commit=true, it triggers a commit via broadcastCommitImportMessage.
// If auto_commit=false, it waits for an explicit CommitImport RPC from the platform.
func (c *Checker) CheckUncommittedJob(job ImportJob) {
	log := mlog.With(mlog.FieldJobID(job.GetJobID()))
	if !job.GetAutoCommit() {
		// Wait for explicit CommitImport from the replication platform.
		return
	}
	// auto_commit=true: trigger commit by broadcasting the WAL message.
	// Repeated invocations across ticks are safe: the broadcaster's exclusive
	// collection-level resource-key lock serializes overlapping broadcasts, the
	// ack callback only transitions when the job is still Uncommitted, and
	// the completed callback is a no-op on replay.
	if c.Hooks.CommitImport == nil {
		log.Error(c.Ctx, "commit hook is nil but auto_commit=true; this is a programming error")
		return
	}
	if err := c.Hooks.CommitImport(c.Ctx, job); err != nil {
		log.Warn(c.Ctx, "auto-commit broadcast failed, will retry on next tick", mlog.Err(err))
	}
}

// checkCommittingJob handles jobs in the Committing state.
// Once all vchannels have acknowledged the commit fence, the job transitions to Completed.
func (c *Checker) CheckCommittingJob(job ImportJob) {
	if job.GetCommitByCoordinator() {
		return // The durable broadcast callback owns the entire new commit.
	}
	log := mlog.With(mlog.FieldJobID(job.GetJobID()))
	// When Vchannels is empty, len == len is trivially true. This handles the degenerate
	// case of a zero-channel import (e.g., empty collection); proceed to Completed immediately.
	if len(job.GetCommittedVchannels()) < len(job.GetVchannels()) {
		return // still waiting for remaining vchannels
	}
	completeTime := time.Now().Format(time.RFC3339)
	if err := c.ImportMeta.UpdateJob(c.Ctx, job.GetJobID(),
		UpdateJobState(internalpb.ImportJobState_Completed),
		UpdateJobCompleteTime(completeTime),
	); err != nil {
		log.Warn(c.Ctx, "failed to transition Committing to Completed", mlog.Err(err))
		return
	}
	totalDuration := job.TotalElapsed()
	metrics.ImportJobLatency.WithLabelValues(metrics.TotalLabel, job.GetVersion().String()).Observe(float64(totalDuration.Milliseconds()))
	log.Info(c.Ctx, "import job Committing done, all vchannels committed",
		mlog.Duration("jobTimeCost/total", totalDuration))
}

func (c *Checker) CheckFailedJob(job ImportJob) {
	if err := c.Meta.AbortFailedImportGroups(c.Ctx, job.GetJobID()); err != nil {
		mlog.Warn(c.Ctx, "cannot reclaim failed import group", mlog.FieldJobID(job.GetJobID()), mlog.Err(err))
		return
	}
	c.tryFailingTasks(job)
}

func (c *Checker) tryFailingTasks(job ImportJob) {
	tasks := c.ImportMeta.GetTaskByJob(c.Ctx, job.GetJobID(), WithStates(datapb.ImportTaskStateV2_Pending,
		datapb.ImportTaskStateV2_InProgress, datapb.ImportTaskStateV2_Completed, datapb.ImportTaskStateV2_Retry))
	if len(tasks) == 0 {
		return
	}
	mlog.Warn(c.Ctx, "Import job has failed, all tasks with the same jobID will be marked as failed",
		mlog.FieldJobID(job.GetJobID()), mlog.String("reason", job.GetReason()))
	for _, task := range tasks {
		err := c.ImportMeta.UpdateTask(c.Ctx, task.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_Failed),
			UpdateReason(job.GetReason()))
		if err != nil {
			mlog.Warn(c.Ctx, "failed to update import task state to failed", WrapTaskLog(task, mlog.Err(err))...)
			continue
		}
	}
}

func (c *Checker) TryTimeoutJob(job ImportJob) {
	switch job.GetState() {
	case internalpb.ImportJobState_Failed, internalpb.ImportJobState_Completed,
		internalpb.ImportJobState_Committing:
		// Fast path on this tick's snapshot only; UpdateJobState enforces the
		// rule against the current state under importMeta's lock.
		return
	}
	// Prepared groups alone do not prove a WAL append was attempted. The
	// durable job marker is set only after all groups pass readiness checks.
	// UpdateJobState also guards a timeout racing the marker write.
	if job.GetCommitBroadcastStarted() {
		return
	}
	timeoutTime := tsoutil.PhysicalTime(job.GetTimeoutTs())
	if time.Now().After(timeoutTime) {
		mlog.Warn(c.Ctx, "Import timeout, expired the specified time limit",
			mlog.FieldJobID(job.GetJobID()), mlog.Time("timeoutTime", timeoutTime))
		err := c.ImportMeta.UpdateJob(c.Ctx, job.GetJobID(), UpdateJobState(internalpb.ImportJobState_Failed),
			UpdateJobReason("import timeout"))
		if err != nil {
			mlog.Warn(c.Ctx, "failed to update job state to Failed", mlog.FieldJobID(job.GetJobID()), mlog.Err(err))
		}
	}
}

func (c *Checker) CheckCollection(collectionID int64, jobs []ImportJob) {
	if len(jobs) == 0 {
		return
	}

	// A Dropping collection counts as dropped.
	if !c.Meta.GetCollection(collectionID).IsCreated() {
		jobs = lo.Filter(jobs, func(job ImportJob, _ int) bool {
			return job.GetState() != internalpb.ImportJobState_Failed &&
				job.GetState() != internalpb.ImportJobState_Completed &&
				job.GetState() != internalpb.ImportJobState_Committing
		})
		for _, job := range jobs {
			err := c.ImportMeta.UpdateJob(c.Ctx, job.GetJobID(), UpdateJobState(internalpb.ImportJobState_Failed),
				UpdateJobReason(fmt.Sprintf("collection %d dropped", collectionID)))
			if err != nil {
				mlog.Warn(c.Ctx, "failed to update job state to Failed", mlog.FieldJobID(job.GetJobID()), mlog.Err(err))
			}
		}
	}
}

func (c *Checker) CheckGC(job ImportJob) {
	if job.GetState() != internalpb.ImportJobState_Completed &&
		job.GetState() != internalpb.ImportJobState_Failed {
		return
	}
	cleanupTime := tsoutil.PhysicalTime(job.GetCleanupTs())
	if time.Now().After(cleanupTime) {
		log := mlog.With(mlog.FieldJobID(job.GetJobID()))
		GCRetention := Params.DataCoordCfg.ImportTaskRetention.GetAsDuration(time.Second)
		log.Info(c.Ctx, "job has reached the GC retention",
			mlog.Time("cleanupTime", cleanupTime), mlog.Duration("GCRetention", GCRetention))
		tasks := c.ImportMeta.GetTaskByJob(c.Ctx, job.GetJobID())
		shouldRemoveJob := true
		for _, task := range tasks {
			if !c.cleanupTaskForGC(job, task.GetTaskID()) {
				shouldRemoveJob = false
			}
		}
		if !shouldRemoveJob {
			return
		}
		// In a CDC replicating cluster, a failed 2PC source import must release the
		// peer cluster's replicated Uncommitted job before we drop it — otherwise the
		// peer is stranded with invisible imported segments and no recovery path, since
		// source GC never touches the peer. Removal of the job is itself the idempotency
		// guard: once gone we never re-broadcast. Auto-commit jobs have no 2PC peer to
		// release, so they skip the gate entirely.
		if c.Hooks.RollbackImport != nil && c.Hooks.GetReplicationRole != nil &&
			job.GetState() == internalpb.ImportJobState_Failed && !job.GetAutoCommit() {
			// The check reaches the streaming balancer future, which blocks until the
			// balancer is registered — under the server-lifetime c.Ctx that would park
			// the GC loop during the window before streamingcoord registers
			// it (e.g. a restart recovering a job already past retention). Bound it like
			// checkCollection does; a timeout is just another indeterminate status.
			replicateCheckCtx, cancel := context.WithTimeout(c.Ctx, 10*time.Second)
			_, replicating, err := c.Hooks.GetReplicationRole(replicateCheckCtx)
			cancel()
			switch {
			case err != nil:
				// Indeterminate replication status (e.g. a transient balancer error during
				// shutdown, when streamingcoord stops before datacoord). Removing the job now
				// could strand a replicating peer's Uncommitted job with no recovery path,
				// which is irreversible — a false "not replicating" costs nothing but a retry,
				// so keep the job and re-evaluate on the next GC tick.
				log.Warn(c.Ctx, "cannot determine replication status before GC of failed import job, will retry", mlog.Err(err))
				return
			case replicating:
				// Broadcast the RollbackImport to release the peer. A transient error keeps
				// the job to retry next tick; a permanent error (standby ErrNotPrimary, or the
				// collection was dropped — itself a replicated DDL, so the peer fails its own
				// job independently) falls through to GC, since retrying it forever would leak
				// the job's metadata.
				//
				// Bound the broadcast like the replication check above: it blocks in
				// BlockUntilDone until every vchannel append succeeds, and under the
				// server-lifetime c.Ctx an unavailable streamingnode would park this
				// loop until shutdown. A timeout is just another transient status —
				// keep the job and retry on the next GC tick. The resource-key lock on
				// the broadcast path is still ctx-insensitive (making it fail-fast is a
				// follow-up), which is one reason this GC loop runs on its own
				// goroutine (see Start): even an unbounded park here can only delay
				// GC, never the import state machine.
				rollbackCtx, rollbackCancel := context.WithTimeout(c.Ctx, 10*time.Second)
				err := c.Hooks.RollbackImport(rollbackCtx, job)
				rollbackCancel()
				if err != nil && !IsPermanentRollbackErr(err) {
					log.Warn(c.Ctx, "failed to broadcast rollback before GC of failed replicate import job, will retry", mlog.Err(err))
					return
				}
				log.Info(c.Ctx, "proceeding with GC of failed replicate import job after rollback attempt")
			}
		}
		err := c.ImportMeta.RemoveJob(c.Ctx, job.GetJobID())
		if err != nil {
			log.Warn(c.Ctx, "remove import job failed", mlog.Err(err))
			return
		}
		log.Info(c.Ctx, "import job removed")
	}
}

func (c *Checker) cleanupTaskForGC(job ImportJob, taskID int64) bool {
	cleaned := false
	cleanup := func() {
		// An in-flight Create may have persisted its assignment while Finalize
		// waited for it. Read the task only after scheduler callbacks drain.
		latest := c.ImportMeta.GetTask(c.Ctx, taskID)
		if latest == nil {
			cleaned = true
			return
		}
		if job.GetState() == internalpb.ImportJobState_Failed {
			// A queued Create must see a terminal state after Finalize releases
			// the task lock, even if the failed-job checker has not run yet.
			if latest.GetState() != datapb.ImportTaskStateV2_Failed {
				if err := c.ImportMeta.UpdateTask(c.Ctx, taskID,
					UpdateState(datapb.ImportTaskStateV2_Failed), UpdateReason(job.GetReason())); err != nil {
					mlog.Warn(c.Ctx, "mark import task failed during GC", WrapTaskLog(latest, mlog.Err(err))...)
					return
				}
			}
			if latest.GetType() == ImportTaskType {
				importTask := latest.(*Task)
				if len(importTask.GetSegmentIDs()) != 0 || len(importTask.GetSortedSegmentIDs()) != 0 {
					return
				}
			}
		}
		if latest.GetNodeID() != meta.NullNodeID {
			if c.Cluster == nil {
				return
			}
			if err := DropImportTask(latest, c.Cluster, c.ImportMeta); err != nil {
				mlog.Warn(c.Ctx, "drop import task during GC failed, will retry", WrapTaskLog(latest, mlog.Err(err))...)
				return
			}
		}
		if err := c.ImportMeta.RemoveTask(c.Ctx, taskID); err != nil {
			mlog.Warn(c.Ctx, "remove task failed during GC", WrapTaskLog(latest, mlog.Err(err))...)
			return
		}
		mlog.Info(c.Ctx, "reached GC retention, task removed", WrapTaskLog(latest)...)
		cleaned = true
	}
	if c.Scheduler != nil {
		c.Scheduler.Finalize(taskID, cleanup)
	} else {
		cleanup()
	}
	return cleaned
}

// isPermanentRollbackErr reports whether a RollbackImport broadcast error is permanent,
// i.e. retrying it can never succeed, so the failed job should still be GC'd rather than
// retried forever (which would leak its metadata). Everything else is treated as transient
// and retried on the next GC tick — misclassifying a transient error as permanent would
// drop a replicating job without releasing the peer, which is irreversible.
func IsPermanentRollbackErr(err error) bool {
	// ErrNotPrimary: this cluster is a replication standby, not the primary that owns the
	// broadcast; its own failed job is independent and safe to drop.
	// ErrCollectionNotFound: the collection was dropped. DropCollection is itself a
	// replicated DDL, so the peer marks its own import job Failed independently — there is
	// no peer left to release, and the broadcast can never succeed.
	// errRollbackImportNoVchannels: the job carries no vchannels (fixed at creation), so
	// the broadcast has no peer to address and can never succeed.
	return errors.Is(err, broadcaster.ErrNotPrimary) || errors.Is(err, merr.ErrCollectionNotFound) ||
		errors.Is(err, ErrRollbackImportNoVchannels)
}
