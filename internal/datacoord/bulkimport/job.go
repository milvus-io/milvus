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
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	importv3pb "github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type jobQuery struct {
	versions      map[internalpb.ImportVersion]struct{}  // nil means any version
	includeStates map[internalpb.ImportJobState]struct{} // nil means any state
	excludeStates map[internalpb.ImportJobState]struct{}
	predicates    []func(ImportJob) bool
}

func buildJobQuery(filters []ImportJobFilter) jobQuery {
	var q jobQuery
	for _, f := range filters {
		if f != nil {
			f(&q)
		}
	}
	return q
}

func (q *jobQuery) matchKey(version internalpb.ImportVersion, state internalpb.ImportJobState) bool {
	if q.versions != nil {
		if _, ok := q.versions[version]; !ok {
			return false
		}
	}
	if q.includeStates != nil {
		if _, ok := q.includeStates[state]; !ok {
			return false
		}
	}
	if _, excluded := q.excludeStates[state]; excluded {
		return false
	}
	return true
}

func (q *jobQuery) matchPredicates(job ImportJob) bool {
	for _, p := range q.predicates {
		if !p(job) {
			return false
		}
	}
	return true
}

func intersectSet[T comparable](cur map[T]struct{}, values []T) map[T]struct{} {
	next := make(map[T]struct{}, len(values))
	for _, v := range values {
		if cur == nil {
			next[v] = struct{}{}
		} else if _, ok := cur[v]; ok {
			next[v] = struct{}{}
		}
	}
	return next
}

type ImportJobFilter func(*jobQuery)

func WithCollectionID(collectionID int64) ImportJobFilter {
	return func(q *jobQuery) {
		q.predicates = append(q.predicates, func(job ImportJob) bool {
			return job.GetCollectionID() == collectionID
		})
	}
}

func WithJobStates(states ...internalpb.ImportJobState) ImportJobFilter {
	return func(q *jobQuery) {
		q.includeStates = intersectSet(q.includeStates, states)
	}
}

func WithJobVersions(versions ...internalpb.ImportVersion) ImportJobFilter {
	return func(q *jobQuery) {
		q.versions = intersectSet(q.versions, versions)
	}
}

func WithoutJobStates(states ...internalpb.ImportJobState) ImportJobFilter {
	return func(q *jobQuery) {
		if len(states) == 0 {
			return
		}
		if q.excludeStates == nil {
			q.excludeStates = make(map[internalpb.ImportJobState]struct{}, len(states))
		}
		for _, state := range states {
			q.excludeStates[state] = struct{}{}
		}
	}
}

type UpdateJobAction func(job ImportJob)

const ImportJobReasonAbortedByUser = "aborted by user"

// UnfailableJobStates are the committed states: the commit fence is out and
// the commit callback may already have made segments visible, so failing the
// job would drop committed data.
var UnfailableJobStates = typeutil.NewSet(
	internalpb.ImportJobState_Committing,
	internalpb.ImportJobState_Completed,
)

// isIllegalJobTransition reports whether moving job to state must be refused.
func isIllegalJobTransition(job ImportJob, state internalpb.ImportJobState) bool {
	return state == internalpb.ImportJobState_Failed &&
		(UnfailableJobStates.Contain(job.GetState()) || job.GetCommitBroadcastStarted())
}

func UpdateJobState(state internalpb.ImportJobState) UpdateJobAction {
	return func(job ImportJob) {
		if isIllegalJobTransition(job, state) {
			mlog.Warn(context.TODO(), "refused illegal import job state transition",
				mlog.FieldJobID(job.GetJobID()),
				mlog.String("from", job.GetState().String()), mlog.String("to", state.String()))
			return
		}
		j := job.(*Job)
		j.State = state
		if state == internalpb.ImportJobState_Failed {
			j.LogicalWriteBytes = 0
		}
		if state == internalpb.ImportJobState_Completed || state == internalpb.ImportJobState_Failed {
			// Remove secret credentials while keeping structural storage.* keys so
			// terminal external-storage jobs retain their external-source identity.
			j.Options = importutilv2.RemoveSourceStorageCredentials(job.GetOptions())
			// releases requested disk resource
			j.RequestedDiskSize = 0
			// set cleanup ts
			dur := Params.DataCoordCfg.ImportTaskRetention.GetAsDuration(time.Second)
			cleanupTime := time.Now().Add(dur)
			cleanupTs := tsoutil.ComposeTSByTime(cleanupTime)
			j.CleanupTs = cleanupTs
			mlog.Info(context.TODO(), "set import job cleanup ts", mlog.FieldJobID(job.GetJobID()),
				mlog.Time("cleanupTime", cleanupTime), mlog.Uint64("cleanupTs", cleanupTs))
		}
	}
}

func UpdateJobReason(reason string) UpdateJobAction {
	return func(job ImportJob) {
		job.(*Job).Reason = reason
	}
}

// UpdateJobCommitBroadcastStarted records the last reversible point of a
// staged import commit. The action runs under importMeta's job lock, so a
// concurrent timeout either wins first or observes this durable marker.
func UpdateJobCommitBroadcastStarted(job ImportJob) {
	if job.GetState() == internalpb.ImportJobState_Uncommitted {
		job.(*Job).CommitBroadcastStarted = true
	}
}

func UpdateRequestedDiskSize(requestSize int64) UpdateJobAction {
	return func(job ImportJob) {
		job.(*Job).RequestedDiskSize = requestSize
	}
}

func UpdateJobCompleteTime(completeTime string) UpdateJobAction {
	return func(job ImportJob) {
		job.(*Job).CompleteTime = completeTime
	}
}

// UpdateJobIDRanges applies the per-file ID ranges allocated and broadcast after
// preimport. The slice is keyed by position: the caller guarantees
// len(ranges) == len(job.GetFiles()), so entry i belongs to Files[i]. Each range is
// sized to that file's exact post-preimport row count, so its size is also the
// cross-cluster divergence authority the gate compares each cluster's local count
// against. The range configures the datanode's PK/RowID cursor.
func UpdateJobIDRanges(ranges []*commonpb.IDRange) UpdateJobAction {
	return func(job ImportJob) {
		j := job.(*Job)
		for i, r := range ranges {
			j.Files[i].IdRange = r
		}
	}
}

type ImportJob interface {
	GetJobID() int64
	GetCollectionID() int64
	GetCollectionName() string
	GetPartitionIDs() []int64
	GetVchannels() []string
	GetReadyVchannels() []string
	GetCommittedVchannels() []string
	GetSchema() *schemapb.CollectionSchema
	GetTimeoutTs() uint64
	GetCleanupTs() uint64
	GetState() internalpb.ImportJobState
	GetReason() string
	GetRequestedDiskSize() int64
	GetCreateTime() string
	GetCompleteTime() string
	GetLogicalWriteBytes() int64
	GetFiles() []*internalpb.ImportFile
	GetSnapshotL0Sources() []*internalpb.SnapshotImportL0Source
	GetOptions() []*commonpb.KeyValuePair
	GetAutoCommit() bool
	GetCommitByCoordinator() bool
	GetCommitBroadcastStarted() bool
	StageElapsed() time.Duration
	TotalElapsed() time.Duration
	GetObjCleaned() bool
	GetDataTs() uint64
	GetVersion() internalpb.ImportVersion
	Clone() ImportJob
}

type Job struct {
	*datapb.ImportJob

	// Immutable timestamps stamped on job creation/restore and advanced on a
	// fresh clone when a persisted state transition commits in ImportMeta.
	createdAt time.Time
	updatedAt time.Time

	// objCleaned records that this checker already removed the job's temporary
	// import_v3 object prefix.
	//
	// It is not persisted: the delete is idempotent, so a restart simply repeats
	// it once. It is also deliberately not copied by Clone: clones are taken
	// under importMeta's lock, while the GC goroutine writes this flag without
	// that lock, so copying it would make every clone read a lock-free
	// GC-owned field. Losing the flag in a clone only costs one repeated,
	// idempotent delete. The GC goroutine is its only reader and writer.
	objCleaned bool

	// snapshotPlan caches the immutable SnapshotImportPlan loaded from object
	// storage so ReshardTask dispatches avoid repeated object-store reads. The
	// atomic holder is shared across Clone() so updates survive metadata clones,
	// and cleared when terminal GC cleans the job's temporary objects.
	snapshotPlan *atomic.Pointer[importv3pb.SnapshotImportPlan]
}

// NewJob wraps a persisted or newly created ImportJob proto with initialized
// immutable stage and total timing anchors.
func NewJob(pb *datapb.ImportJob) *Job {
	now := time.Now()
	return &Job{
		ImportJob:    pb,
		createdAt:    now,
		updatedAt:    now,
		snapshotPlan: &atomic.Pointer[importv3pb.SnapshotImportPlan]{},
	}
}

// StageElapsed returns the duration since the job entered its current state.
func (j *Job) StageElapsed() time.Duration {
	if j.updatedAt.IsZero() {
		return 0
	}
	return time.Since(j.updatedAt)
}

// TotalElapsed returns the duration since the job was created or restored.
func (j *Job) TotalElapsed() time.Duration {
	if j.createdAt.IsZero() {
		return 0
	}
	return time.Since(j.createdAt)
}

// GetObjCleaned reports whether this process already removed the job's
// temporary import_v3 object prefix. Only the GC goroutine may call it: the
// flag is written without importMeta's lock.
func (j *Job) GetObjCleaned() bool {
	return j.objCleaned
}

// markObjCleaned records that the temporary object prefix is gone. Only the GC
// goroutine calls it. The write needs no lock: no other field of a shared job
// is mutated in place (updates clone and replace under importMeta's lock) and
// no other goroutine reads this field.
func (j *Job) markObjCleaned() {
	j.objCleaned = true
}

func (j *Job) getSnapshotPlan() *importv3pb.SnapshotImportPlan {
	if j == nil || j.snapshotPlan == nil {
		return nil
	}
	return j.snapshotPlan.Load()
}

func (j *Job) setSnapshotPlan(plan *importv3pb.SnapshotImportPlan) {
	if j == nil || j.snapshotPlan == nil {
		return
	}
	j.snapshotPlan.Store(plan)
}

func (j *Job) clearSnapshotPlan() {
	if j == nil || j.snapshotPlan == nil {
		return
	}
	j.snapshotPlan.Store(nil)
}

func (j *Job) Clone() ImportJob {
	return &Job{
		ImportJob:    proto.Clone(j.ImportJob).(*datapb.ImportJob),
		createdAt:    j.createdAt,
		updatedAt:    j.updatedAt,
		snapshotPlan: j.snapshotPlan,
	}
}
