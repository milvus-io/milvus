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

package targets

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

var errUnsupportedCompactionTarget = errors.New("unsupported compaction target")

type CompactionTargetMeta struct {
	sync.RWMutex
	ctx     context.Context
	catalog metastore.GenericCatalog
	targets map[int64]compactionTarget
}

func NewCompactionTargetMeta(ctx context.Context, catalog metastore.GenericCatalog) (*CompactionTargetMeta, error) {
	mt := &CompactionTargetMeta{
		ctx:     ctx,
		catalog: catalog,
		targets: make(map[int64]compactionTarget),
	}
	if err := mt.reloadFromKV(); err != nil {
		return nil, err
	}
	return mt, nil
}

func (m *CompactionTargetMeta) reloadFromKV() error {
	tr := timerecord.NewTimeRecorder("compactionTargetMeta-reloadFromKV")
	targets, err := metastore.ListValues[*datapb.CompactionTarget](m.ctx, m.catalog, metastore.CompactionTargetType, nil)
	if err != nil {
		return err
	}
	loadedTargets := make(map[int64]compactionTarget, len(targets))
	for _, target := range targets {
		runtimeTarget, err := newCompactionTarget(target)
		if err != nil {
			mlog.Warn(m.ctx, "materialize inert compaction target",
				mlog.Int64("targetID", target.GetTargetID()),
				mlog.FieldCollectionID(target.GetCollectionID()),
				mlog.String("intent", target.GetIntent().String()),
				mlog.Err(err))
		}
		loadedTargets[target.GetTargetID()] = runtimeTarget
	}
	m.targets = loadedTargets
	mlog.Info(m.ctx, "DataCoord compactionTargetMeta reloadFromKV done", mlog.Duration("duration", tr.ElapseSpan()))
	return nil
}

// GetCompactionTarget returns a cloned target by ID, or nil when the target is
// not loaded in DataCoord memory.
func (m *CompactionTargetMeta) GetCompactionTarget(targetID int64) *datapb.CompactionTarget {
	m.RLock()
	defer m.RUnlock()

	target, ok := m.targets[targetID]
	if !ok {
		return nil
	}
	return target.Clone()
}

// GetCompactionTargetStatus returns the persisted record and whether its
// materialized runtime behavior is active from one consistent snapshot.
func (m *CompactionTargetMeta) GetCompactionTargetStatus(targetID int64) (*datapb.CompactionTarget, bool) {
	m.RLock()
	defer m.RUnlock()

	target, ok := m.targets[targetID]
	if !ok {
		return nil, false
	}
	return target.Clone(), target.active()
}

// GetCompactionTargets returns cloned targets keyed by target ID.
func (m *CompactionTargetMeta) GetCompactionTargets() map[int64]*datapb.CompactionTarget {
	m.RLock()
	defer m.RUnlock()

	targets := make(map[int64]*datapb.CompactionTarget, len(m.targets))
	for targetID, target := range m.targets {
		targets[targetID] = target.Clone()
	}
	return targets
}

func (m *CompactionTargetMeta) GetActiveCompactionTargets() map[int64]compactionTarget {
	m.RLock()
	defer m.RUnlock()

	active := make(map[int64]compactionTarget)
	for targetID, target := range m.targets {
		if target.active() {
			active[targetID] = target
		}
	}
	return active
}

// SaveCompactionTarget persists a target before updating the in-memory cache.
func (m *CompactionTargetMeta) SaveCompactionTarget(ctx context.Context, target *datapb.CompactionTarget) error {
	if target == nil {
		return nil
	}
	m.Lock()
	defer m.Unlock()

	if err := m.catalog.Update(ctx, metastore.SaveCompactionTarget(target)); err != nil {
		mlog.Error(ctx, "meta update: save compaction target failed",
			mlog.Int64("targetID", target.GetTargetID()),
			mlog.FieldCollectionID(target.GetCollectionID()),
			mlog.Err(err))
		return err
	}
	m.upsertCompactionTargetLocked(target)
	mlog.Info(ctx, "meta update: save compaction target done",
		mlog.Int64("targetID", target.GetTargetID()),
		mlog.FieldCollectionID(target.GetCollectionID()),
		mlog.String("intent", target.GetIntent().String()),
		mlog.String("state", target.GetState().String()))
	return nil
}

// UpdateCompactionTargetState persists a state transition and mirrors it
// into the in-memory cache when the target is loaded.
func (m *CompactionTargetMeta) UpdateCompactionTargetState(ctx context.Context, targetID int64, state datapb.TargetState) error {
	m.Lock()
	defer m.Unlock()

	target, loaded := m.targets[targetID]
	var updated *datapb.CompactionTarget
	if loaded {
		updated = target.Clone()
	}
	inactivatedAtTS, changed := evaluateCompactionTargetStateChange(updated, state)
	if !changed {
		mlog.Info(ctx, "meta update: skip unchanged compaction target state",
			mlog.Int64("targetID", targetID),
			mlog.String("state", state.String()))
		return nil
	}
	if err := m.saveCompactionTargetState(ctx, targetID, state, inactivatedAtTS); err != nil {
		mlog.Error(ctx, "meta update: update compaction target state failed",
			mlog.Int64("targetID", targetID),
			mlog.String("state", state.String()),
			mlog.Err(err))
		return err
	}
	if loaded {
		updated.State = state
		updated.InactivatedAtTS = inactivatedAtTS
		m.upsertCompactionTargetLocked(updated)
	}
	mlog.Info(ctx, "meta update: update compaction target state done",
		mlog.Int64("targetID", targetID),
		mlog.String("state", state.String()),
		mlog.Uint64("inactivatedAtTS", inactivatedAtTS))
	return nil
}

// saveCompactionTargetState reads the stored target, sets its state and
// saves it back. A target missing from the catalog fails with
// merr.ErrIoKeyNotFound, whether or not it is loaded. On a backend that
// reports revisions the write is guarded by the read's revision, so a
// target changed or deleted after the read (a former leader still
// writing) is not overwritten: the write fails with an error matching
// predicates.ErrNotMet. Without revisions (TiKV) it is unguarded, as before.
func (m *CompactionTargetMeta) saveCompactionTargetState(ctx context.Context, targetID int64,
	state datapb.TargetState, inactivatedAtTS uint64,
) error {
	v, revision, err := m.catalog.Get(ctx, metastore.CompactionTargetType, []string{strconv.FormatInt(targetID, 10)})
	if err != nil {
		return err
	}
	record := v.(*datapb.CompactionTarget)
	record.State = state
	if state == datapb.TargetState_TARGET_STATE_INACTIVE {
		record.InactivatedAtTS = inactivatedAtTS
	} else {
		record.InactivatedAtTS = 0
	}
	action := metastore.SaveCompactionTarget(record)
	if revision > 0 {
		action = action.If(metastore.UnchangedSince(revision))
	}
	return m.catalog.Update(ctx, action)
}

// DropCompactionTarget removes a target from KV and memory.
func (m *CompactionTargetMeta) DropCompactionTarget(ctx context.Context, targetID int64) error {
	m.Lock()
	defer m.Unlock()

	var collectionID int64
	if target, ok := m.targets[targetID]; ok {
		collectionID = target.GetCollectionID()
	}
	if err := m.catalog.Update(ctx, metastore.DropCompactionTarget(targetID)); err != nil {
		mlog.Error(ctx, "meta update: drop compaction target failed",
			mlog.Int64("targetID", targetID),
			mlog.FieldCollectionID(collectionID),
			mlog.Err(err))
		return err
	}
	delete(m.targets, targetID)
	mlog.Info(ctx, "meta update: drop compaction target done",
		mlog.Int64("targetID", targetID),
		mlog.FieldCollectionID(collectionID))
	return nil
}

func (m *CompactionTargetMeta) upsertCompactionTargetLocked(target *datapb.CompactionTarget) {
	if target == nil {
		return
	}
	runtimeTarget, err := newCompactionTarget(target)
	if err != nil {
		mlog.Warn(m.ctx, "materialize inert compaction target",
			mlog.Int64("targetID", target.GetTargetID()),
			mlog.FieldCollectionID(target.GetCollectionID()),
			mlog.String("intent", target.GetIntent().String()),
			mlog.Err(err))
	}
	m.targets[target.GetTargetID()] = runtimeTarget
}

type compactionTargetFactory interface {
	Create(ctx context.Context, alloc allocator.Allocator) (*datapb.CompactionTarget, error)
}

type manualRewriteCompactionTarget struct {
	collectionID int64
	segmentIDs   []int64
}

var _ compactionTargetFactory = (*manualRewriteCompactionTarget)(nil)

func NewManualRewriteCompactionTarget(collectionID int64, segmentIDs []int64) *manualRewriteCompactionTarget {
	return &manualRewriteCompactionTarget{
		collectionID: collectionID,
		segmentIDs:   sortedCompactionTargetSegmentIDs(segmentIDs),
	}
}

func (target *manualRewriteCompactionTarget) Create(ctx context.Context, alloc allocator.Allocator) (*datapb.CompactionTarget, error) {
	if target.collectionID <= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("finite compaction target requires a collection scope")
	}
	targetID, activatedAtTS, err := allocCompactionTargetIdentity(ctx, alloc)
	if err != nil {
		return nil, err
	}
	return &datapb.CompactionTarget{
		TargetID:      targetID,
		CollectionID:  target.collectionID,
		Intent:        datapb.TargetIntent_INTENT_REWRITE,
		Properties:    target.Properties(),
		ExpectedTS:    activatedAtTS,
		TailLimit:     0,
		State:         datapb.TargetState_TARGET_STATE_ACTIVE,
		ActivatedAtTS: activatedAtTS,
	}, nil
}

func (target *manualRewriteCompactionTarget) Properties() map[string]string {
	return compactionTargetSegmentIDProperties(target.segmentIDs)
}

// compactionTarget defines the runtime behavior of a persisted target. Finite
// targets are collection-scoped; invalid persisted records remain durable but
// are materialized as inert runtime targets.
type compactionTarget interface {
	Clone() *datapb.CompactionTarget
	GetCollectionID() int64
	CompactionType() datapb.CompactionType
	active() bool
	MatchFilters() []meta.SegmentFilter
	Satisfied(matches []*meta.SegmentInfo) bool
}

type baseCompactionTarget struct {
	*datapb.CompactionTarget
	compactionType datapb.CompactionType
	rule           targetRule
}

var _ compactionTarget = (*baseCompactionTarget)(nil)

func newCompactionTarget(target *datapb.CompactionTarget) (compactionTarget, error) {
	if target == nil {
		return nil, merr.WrapErrParameterInvalidMsg("nil compaction target record")
	}
	runtimeTarget := &baseCompactionTarget{
		CompactionTarget: proto.Clone(target).(*datapb.CompactionTarget),
	}
	switch target.GetIntent() {
	case datapb.TargetIntent_INTENT_REWRITE:
		if runtimeTarget.finite() && runtimeTarget.GetCollectionID() <= 0 {
			return runtimeTarget, merr.WrapErrParameterInvalidMsg("finite compaction target requires a collection scope")
		}
		rule, err := newRewriteRule(runtimeTarget.CompactionTarget)
		if err != nil {
			return runtimeTarget, err
		}
		runtimeTarget.compactionType = datapb.CompactionType_MixCompaction
		runtimeTarget.rule = rule
		return runtimeTarget, nil
	default:
		return runtimeTarget, errUnsupportedCompactionTarget
	}
}

func (target *baseCompactionTarget) Clone() *datapb.CompactionTarget {
	if target == nil || target.CompactionTarget == nil {
		return nil
	}
	return proto.Clone(target.CompactionTarget).(*datapb.CompactionTarget)
}

func (target *baseCompactionTarget) CompactionType() datapb.CompactionType {
	if target == nil {
		return datapb.CompactionType_UndefinedCompaction
	}
	return target.compactionType
}

func (target *baseCompactionTarget) active() bool {
	return target != nil &&
		target.CompactionTarget != nil &&
		target.rule != nil &&
		target.CompactionType() != datapb.CompactionType_UndefinedCompaction &&
		target.GetState() == datapb.TargetState_TARGET_STATE_ACTIVE
}

func (target *baseCompactionTarget) finite() bool {
	return target.GetTailLimit() >= 0
}

func (target *baseCompactionTarget) scopeIn(segment *meta.SegmentInfo) bool {
	if target == nil || target.CompactionTarget == nil || segment == nil {
		return false
	}
	if target.GetCollectionID() != 0 && segment.GetCollectionID() != target.GetCollectionID() {
		return false
	}
	if target.finite() && segment.GetDmlPosition().GetTimestamp() > target.GetExpectedTS() {
		return false
	}
	return true
}

func (target *baseCompactionTarget) match(segment *meta.SegmentInfo) bool {
	return target != nil &&
		target.rule != nil &&
		target.scopeIn(segment) &&
		policy.IsNormalManualCompactionSegment(segment) &&
		target.rule.Match(segment)
}

// MatchFilters returns the complete authoritative semantic match filters for the target.
func (target *baseCompactionTarget) MatchFilters() []meta.SegmentFilter {
	filters := make([]meta.SegmentFilter, 0, 2)
	if target != nil && target.CompactionTarget != nil && target.GetCollectionID() != 0 {
		filters = append(filters, meta.WithCollection(target.GetCollectionID()))
	}
	return append(filters, meta.SegmentFilterFunc(target.match))
}

func (target *baseCompactionTarget) Satisfied(matches []*meta.SegmentInfo) bool {
	tail := target.GetTailLimit()
	if tail < 0 {
		return false
	}
	matchedByLabel := make(map[view.CompactionGroupLabel]int64)
	for _, segment := range matches {
		label := view.CompactionGroupLabel{
			CollectionID: segment.GetCollectionID(),
			PartitionID:  segment.GetPartitionID(),
			Channel:      segment.GetInsertChannel(),
			SplitTarget:  segment.GetSplitTargetVchannel(),
		}
		matchedByLabel[label]++
		if matchedByLabel[label] > int64(tail) {
			return false
		}
	}
	return true
}

func allocCompactionTargetIdentity(ctx context.Context, alloc allocator.Allocator) (int64, uint64, error) {
	if alloc == nil {
		return 0, 0, merr.WrapErrParameterInvalidMsg("compaction target allocator is nil")
	}
	targetID, err := alloc.AllocID(ctx)
	if err != nil {
		return 0, 0, err
	}
	activatedAtTS, err := alloc.AllocTimestamp(ctx)
	if err != nil {
		return 0, 0, err
	}
	return targetID, activatedAtTS, nil
}

// evaluateCompactionTargetStateChange returns the timestamp to persist and
// whether persistence is needed. Inactive targets require an inactivation
// timestamp; every other state clears it.
func evaluateCompactionTargetStateChange(target *datapb.CompactionTarget, state datapb.TargetState) (inactivatedAtTS uint64, changed bool) {
	if state == datapb.TargetState_TARGET_STATE_INACTIVE {
		if target != nil && target.GetState() == state && target.GetInactivatedAtTS() != 0 {
			return target.GetInactivatedAtTS(), false
		}
		return tsoutil.ComposeTSByTime(time.Now()), true
	}
	if target != nil && target.GetState() == state && target.GetInactivatedAtTS() == 0 {
		return 0, false
	}
	return 0, true
}
