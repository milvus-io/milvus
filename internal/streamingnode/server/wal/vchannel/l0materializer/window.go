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

// Package l0materializer converts the shared WALSummary's mutation records into
// L0 segments. Summary owns mutation payloads; explicit requests retain WAL handles.
package l0materializer

import (
	"context"
	"io"
	"math"
	"sort"
	"sync"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

// Config wires one VChannel's materialization consumer.
type Config struct {
	SchemaAt             func(uint64) *schemapb.CollectionSchema
	VChannel             string
	MaterializedTimeTick uint64
	Reader               walsummary.TransformReader
	MaterializeMaxRows   uint64
	MaterializeMaxBytes  uint64
	Materializer         Materializer
	Runtime              moduleapi.Runtime
	// Invoked after successful output, outside the window lock and before the
	// next batch. The owner mirrors this frontier into its dirty VChannelMeta.
	OnMaterialized func(uint64)
	// Report the first terminal failure even when no explicit Flush is waiting.
	OnFatal func(error)
}

// L0Materializer keeps a constant-sized window (M,W] subject to L1 bound L.
// Only one bounded batch executes at a time. Only explicit Flush requests
// retain source handles; mutation payloads remain owned by Summary.
type L0Materializer struct {
	schemaAt              func(uint64) *schemapb.CollectionSchema
	mu                    sync.Mutex
	materializeMu         sync.Mutex
	vchannel              string
	materializedTimeTick  uint64
	requestedThrough      uint64
	pendingFlushes        []message.RetainedImmutableMessage
	backlogThrough        uint64
	activeGoal            uint64
	capacityProbeThrough  uint64
	capacityCheckedSafe   uint64 // safe prefix already checked below capacity
	lastMutationTimeTick  uint64 // includes recovered mutations ahead of replay
	summaryTailChecked    bool
	materializeUpperBound uint64
	upperBoundSeq         uint64
	pressureThrough       uint64
	reader                walsummary.TransformReader
	materializeMaxRows    uint64
	materializeMaxBytes   uint64
	materializer          Materializer
	runtime               moduleapi.Runtime
	onMaterialized        func(uint64)
	onFatal               func(error)
	task                  *materializeTask
	terminalErr           error
}

func New(config Config) *L0Materializer {
	if config.MaterializeMaxRows == 0 {
		config.MaterializeMaxRows = defaultMaterializeMaxRows
	}
	if config.MaterializeMaxBytes == 0 {
		config.MaterializeMaxBytes = defaultMaterializeMaxBytes
	}
	return &L0Materializer{
		schemaAt: config.SchemaAt,
		vchannel: config.VChannel, materializedTimeTick: config.MaterializedTimeTick,
		requestedThrough: config.MaterializedTimeTick, materializeUpperBound: math.MaxUint64,
		reader: config.Reader, materializer: config.Materializer,
		materializeMaxRows: config.MaterializeMaxRows, materializeMaxBytes: config.MaterializeMaxBytes,
		runtime: config.Runtime, onMaterialized: config.OnMaterialized, onFatal: config.OnFatal,
	}
}

func (m *L0Materializer) MaterializedTimeTick() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.materializedTimeTick
}

// ObserveMessage runs after Summary and Segment observation. Classification
// records only the outer TimeTick; it neither builds nor copies a TransformLogEntry.
func (m *L0Materializer) ObserveMessage(msg message.ImmutableMessage) {
	if msg.VChannel() != m.vchannel && msg.VChannel() != "" && !msg.IsPChannelLevel() {
		return
	}
	kind := messageutil.ClassifyTransformLogMessage(msg)
	if kind == messageutil.TransformLogKindNone {
		return
	}
	m.mu.Lock()
	tt := msg.TimeTick()
	m.requestedThrough = max(m.requestedThrough, tt)
	if kind.IsMutation() {
		m.lastMutationTimeTick = max(m.lastMutationTimeTick, tt)
	}
	task := m.scheduleLocked()
	m.mu.Unlock()
	m.submit(task)
}

// SetMaterializeUpperBound independently wakes work after L1 final commit.
func (m *L0Materializer) SetMaterializeUpperBound(tt uint64) bool {
	return m.setUpperBound(0, tt)
}

// SyncMaterializeUpperBound ignores callbacks overtaken by a newer L1 snapshot.
// The owner assigns sequence numbers under its lock but submits work outside it.
func (m *L0Materializer) SyncMaterializeUpperBound(seq, tt uint64) bool {
	if seq == 0 {
		return false
	}
	return m.setUpperBound(seq, tt)
}

func (m *L0Materializer) setUpperBound(seq, tt uint64) bool {
	m.mu.Lock()
	if seq != 0 {
		if seq <= m.upperBoundSeq {
			m.mu.Unlock()
			return false
		}
		m.upperBoundSeq = seq
	}
	if tt == m.materializeUpperBound {
		m.mu.Unlock()
		return false
	}
	m.materializeUpperBound = tt
	task := m.scheduleLocked()
	m.mu.Unlock()
	m.submit(task)
	return task != nil
}

func (m *L0Materializer) HasPendingMaterializeTask() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.task != nil
}

// RequestFlush retains an explicit completion request until L0 output succeeds
// and the owner installs dirty recovery metadata. Until then its handle pins
// the checkpoint, so restart reconstructs the request from WAL replay.
// L >= F proves all earlier L1 segments have completed final commit.
func (m *L0Materializer) RequestFlush(owned message.RetainedImmutableMessage) {
	m.mu.Lock()
	if m.terminalErr != nil {
		m.mu.Unlock()
		owned.IntoPoisoned()
		return
	}
	through := owned.Message().TimeTick()
	if through <= m.materializedTimeTick {
		m.mu.Unlock()
		return
	}
	// Requests arrive in WAL order. Keep each handle even when targets coalesce.
	m.pendingFlushes = append(m.pendingFlushes, owned.Clone())
	task := m.scheduleLocked()
	m.mu.Unlock()
	m.submit(task)
}

// RequestBacklogThrough is driven by Summary's existing backlog governance.
// It cannot extend W: restored Summary may contain data ahead of replay.
func (m *L0Materializer) RequestBacklogThrough(through uint64) {
	m.mu.Lock()
	m.backlogThrough = max(m.backlogThrough, through)
	task := m.scheduleLocked()
	m.mu.Unlock()
	m.submit(task)
}

// PromoteThrough raises the priority of admitted work without forcing a
// below-capacity Delete tail. A blocked Flush can become runnable on L1 commit.
func (m *L0Materializer) PromoteThrough(through uint64) {
	m.mu.Lock()
	m.pressureThrough = max(m.pressureThrough, through)
	task := m.task
	promote := task != nil && m.underPressureLocked(task.target)
	m.mu.Unlock()
	if promote {
		task.priority.Promote()
	}
}

func (m *L0Materializer) underPressureLocked(target uint64) bool {
	return target <= m.pressureThrough ||
		len(m.pendingFlushes) > 0 && m.pendingFlushes[0].Message().TimeTick() <= m.pressureThrough
}

// SYNC_UP requests can arrive without a FlushBarrier. Recheck the first
// outstanding cut on every batch, coalescing only gaps without Deletes.
func (m *L0Materializer) limitToFlushLocked(target uint64) uint64 {
	if len(m.pendingFlushes) > 0 {
		first := m.pendingFlushes[0].Message().TimeTick()
		if first > m.materializedTimeTick && first < target &&
			(m.reader == nil || m.reader.TransformStats(m.vchannel, first, target).UpperBytes > 0) {
			return first
		}
	}
	return target
}

func (m *L0Materializer) scheduleLocked() *materializeTask {
	safe := min(m.requestedThrough, m.materializeUpperBound)
	if m.terminalErr != nil || m.runtime.Scheduler == nil || m.task != nil || safe <= m.materializedTimeTick {
		return nil
	}
	target := safe
	capacity := false
	// Coalesce only ready requests; a later blocked Flush must not hold back
	// the already-safe prefix. Handles arrive in WAL order.
	flushThrough := uint64(0)
	if n := sort.Search(len(m.pendingFlushes), func(i int) bool {
		return m.pendingFlushes[i].Message().TimeTick() > safe
	}); n > 0 {
		flushThrough = m.pendingFlushes[n-1].Message().TimeTick()
	}
	switch {
	case m.activeGoal > m.materializedTimeTick:
		if m.activeGoal > safe {
			return nil
		}
		target = m.limitToFlushLocked(m.activeGoal)
	case flushThrough > m.materializedTimeTick:
		target = m.limitToFlushLocked(flushThrough)
		m.activeGoal = target
	case min(m.backlogThrough, safe) > m.materializedTimeTick:
		target = min(m.backlogThrough, safe)
		m.activeGoal = target
	default:
		if m.reader == nil || safe <= m.capacityCheckedSafe {
			return nil
		}
		// Ordered observation closes the checked prefix. Advancing W or L
		// without any further mutation cannot increase its logical bytes.
		if m.summaryTailChecked && m.lastMutationTimeTick <= m.capacityCheckedSafe {
			m.capacityCheckedSafe = safe
			return nil
		}
		stats := m.reader.TransformStats(m.vchannel, m.materializedTimeTick, safe)
		if stats.UpperBytes < m.materializeMaxBytes || stats.LastTimeTick <= m.capacityProbeThrough {
			m.capacityCheckedSafe = safe
			// Replay can skip pre-checkpoint mutations still blocked by L.
			// Discover them once before relying on live mutation observation.
			if !m.summaryTailChecked {
				tail := m.reader.TransformStats(m.vchannel, safe, math.MaxUint64)
				m.lastMutationTimeTick = max(m.lastMutationTimeTick, tail.LastTimeTick)
				m.summaryTailChecked = true
			}
			return nil
		}
		capacity = true
	}
	m.task = &materializeTask{materializer: m, target: target, capacity: capacity}
	if m.underPressureLocked(target) {
		m.task.priority.Promote()
	}
	return m.task
}

func (m *L0Materializer) submit(task *materializeTask) {
	if task != nil {
		task.priority.Submit(m.runtime.Scheduler, task)
	}
}

type terminalMaterializeError struct{ err error }

func (e terminalMaterializeError) Error() string { return e.err.Error() }
func (e terminalMaterializeError) Unwrap() error { return e.err }

// Match Summary chunk reads. Unexpected EOF during output registration may
// instead be a transient network failure, so only mark it at the reader.
func classifySummaryReadError(err error) error {
	if !merr.IsCanceledOrTimeout(err) && (errors.Is(err, io.ErrUnexpectedEOF) || isTerminalMaterializeError(err)) {
		return terminalMaterializeError{err: err}
	}
	return err
}

func isTerminalMaterializeError(err error) bool {
	var terminal terminalMaterializeError
	return errors.As(err, &terminal) || errors.IsAny(err, merr.ErrDataIntegrity, walsummary.ErrStoreCorrupted) ||
		merr.IsNonRetryableErr(err)
}

// Stop admission and detach the queued handles atomically with RequestFlush.
func (m *L0Materializer) markTerminal(err error) (handles []message.RetainedImmutableMessage, first bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.terminalErr == nil {
		m.terminalErr = err
		first = true
	}
	m.task = nil
	handles = m.pendingFlushes
	m.pendingFlushes = nil
	return handles, first
}

// Finalizers can re-enter the owner. Release outside both materializer locks.
func poisonFlushHandles(ctx context.Context, vchannel string, handles []message.RetainedImmutableMessage, err error) {
	for _, handle := range handles {
		handle.PoisonedRelease()
	}
	clear(handles)
	mlog.Error(ctx, "L0 materializer stopped on terminal error, poisoned pending flush handles",
		mlog.FieldVChannel(vchannel), mlog.Err(err))
}

func (m *L0Materializer) materialize(ctx context.Context, target uint64, capacity bool, outputs batchOutputs) error {
	m.mu.Lock()
	after := m.materializedTimeTick
	safe := min(target, m.requestedThrough, m.materializeUpperBound)
	m.mu.Unlock()
	if safe <= after {
		return nil
	}
	// Keep fenced work scheduled: Release has no wakeup callback. Complete
	// the pre-cut prefix first, as its handles may be holding the fence.
	bound := m.runtime.FlushBarrier.AllowedUpperBound(m.vchannel)
	if bound <= after {
		return nodescheduler.ErrDelay
	}
	target = min(safe, bound)
	if m.reader == nil {
		return merr.WrapErrServiceInternalMsg("L0 materializer summary reader is nil")
	}
	if capacity {
		ready, err := m.checkCapacity(ctx, after, target)
		if err != nil {
			return err
		}
		if !ready {
			if bound < safe {
				return nodescheduler.ErrDelay
			}
			m.mu.Lock()
			m.capacityProbeThrough = max(m.capacityProbeThrough, target)
			m.capacityCheckedSafe = max(m.capacityCheckedSafe, target)
			m.mu.Unlock()
			return nil
		}
	}
	batch, err := m.reader.ReadTransform(ctx, m.vchannel, after, target, walsummary.ReadLimits{MaxRows: m.materializeMaxRows, MaxBytes: m.materializeMaxBytes})
	if err != nil {
		return classifySummaryReadError(err)
	}
	if batch.FastForwardTimeTick > after {
		return merr.WrapErrDataIntegrityMsg("L0 materialized position %d precedes summary fast-forward %d", after, batch.FastForwardTimeTick)
	}
	if batch.CoveredThrough <= after {
		return nodescheduler.ErrDelay
	}
	if len(batch.Entries) > 0 {
		if m.materializer == nil {
			return merr.WrapErrServiceInternalMsg("L0 materializer output writer is nil")
		}
		if err := m.materializer.Materialize(ctx, MaterializeRequest{
			VChannel: m.vchannel, TargetTimeTick: batch.CoveredThrough, Entries: batch.Entries,
			MaxRows: m.materializeMaxRows, MaxBytes: m.materializeMaxBytes,
			SchemaAt: m.schemaAt, outputs: outputs,
		}); err != nil {
			return err
		}
	}
	// Install dirty metadata before exposing completion to either retained
	// handles or a concurrent RequestFlush that may already be covered by M.
	if m.onMaterialized != nil {
		m.onMaterialized(batch.CoveredThrough)
	}
	m.mu.Lock()
	m.materializedTimeTick = batch.CoveredThrough
	m.capacityProbeThrough = 0
	m.capacityCheckedSafe = m.materializedTimeTick
	if m.materializedTimeTick >= m.activeGoal {
		m.activeGoal = 0
	}
	n := 0
	for n < len(m.pendingFlushes) && m.pendingFlushes[n].Message().TimeTick() <= m.materializedTimeTick {
		n++
	}
	completed := m.pendingFlushes[:n:n]
	m.pendingFlushes = m.pendingFlushes[n:]
	if len(m.pendingFlushes) == 0 {
		m.pendingFlushes = nil
	}
	m.mu.Unlock()
	// Finalizers can re-enter checkpoint/owner code. Never release under mu.
	for _, handle := range completed {
		handle.Release()
	}
	clear(completed)
	return nil
}

// checkCapacity resolves only uncertain boundary sections. Row limits govern
// output batches, not admission; the probe is bounded by the byte target.
func (m *L0Materializer) checkCapacity(ctx context.Context, after, target uint64) (bool, error) {
	stats := m.reader.TransformStats(m.vchannel, after, target)
	if stats.Bytes >= m.materializeMaxBytes {
		return true, nil
	}
	if stats.UpperBytes < m.materializeMaxBytes {
		return false, nil
	}
	batch, err := m.reader.ReadTransform(ctx, m.vchannel, after, target, walsummary.ReadLimits{MaxBytes: m.materializeMaxBytes})
	if err != nil {
		return false, classifySummaryReadError(err)
	}
	if batch.FastForwardTimeTick > after {
		return false, merr.WrapErrDataIntegrityMsg("L0 materialized position %d precedes summary fast-forward %d", after, batch.FastForwardTimeTick)
	}
	return batch.Bytes >= m.materializeMaxBytes || batch.CoveredThrough < min(target, batch.ReadableThrough), nil
}
