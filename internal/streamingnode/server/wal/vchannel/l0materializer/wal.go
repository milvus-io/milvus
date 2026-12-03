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

package l0materializer

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// WALConfig wires the temporary retained-message consumer.
type WALConfig struct {
	SchemaAt             func(uint64) *schemapb.CollectionSchema
	VChannel             string
	MaterializedTimeTick uint64
	MaterializeMaxBytes  uint64
	MaterializeMaxRows   uint64
	Runtime              moduleapi.Runtime
	Materializer         Materializer
	OnMaterialized       func(uint64)
	// Every earlier L1 must have completed final DataCoord publication.
	// Object writes and Growing registration alone do not satisfy this gate.
	EarlierSegmentsFlushed func(uint64) bool
}

// WALMaterializer holds DELETE/UPDATE handles until L0 output is registered with
// DataCoord. This makes the global recovery checkpoint safe for legacy queries.
// TODO: Remove after enabling queryview and reconnect the Summary materializer.
// Materialization waits for earlier L1 final commits across all partitions.
type WALMaterializer struct {
	schemaAt               func(uint64) *schemapb.CollectionSchema
	earlierSegmentsFlushed func(uint64) bool
	mu                     sync.Mutex
	vchannel               string
	materialized           uint64
	observed               uint64
	pending                []pendingWALMessage
	pendingBytes           uint64
	pendingSince           time.Time
	flushThrough           uint64
	pressureThrough        uint64
	maxBytes               uint64
	maxRows                uint64
	runtime                moduleapi.Runtime
	writer                 Materializer
	onMaterialized         func(uint64)
	task                   *walMaterializeTask
	terminalErr            error
}

type pendingWALMessage struct {
	message.RetainedImmutableMessage
	charge    uint64 // Pending buffer trigger.
	taskBytes uint64 // Retained payload and decoded row budget.
}

func NewWALMaterializer(config WALConfig) *WALMaterializer {
	return &WALMaterializer{
		schemaAt:               config.SchemaAt,
		vchannel:               config.VChannel,
		materialized:           config.MaterializedTimeTick,
		observed:               config.MaterializedTimeTick,
		maxBytes:               config.MaterializeMaxBytes,
		maxRows:                config.MaterializeMaxRows,
		runtime:                config.Runtime,
		writer:                 config.Materializer,
		onMaterialized:         config.OnMaterialized,
		earlierSegmentsFlushed: config.EarlierSegmentsFlushed,
	}
}

func (m *WALMaterializer) MaterializedTimeTick() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.materialized
}

func (m *WALMaterializer) ObserveMessage(ctx context.Context, retained message.RetainedImmutableMessage) error {
	msg := retained.Message()
	flush := isL0FlushMessage(msg.MessageType())
	mutation := messageutil.ClassifyTransformLogMessage(msg).IsMutation()
	m.mu.Lock()
	if m.terminalErr != nil {
		err := m.terminalErr
		m.mu.Unlock()
		if mutation || flush {
			retained.IntoPoisoned()
		}
		return err
	}
	if msg.TimeTick() <= m.observed {
		m.mu.Unlock()
		return nil
	}
	if !mutation && !flush {
		m.observed = msg.TimeTick()
		m.mu.Unlock()
		return nil
	}
	var charge, taskBytes uint64
	if mutation {
		var err error
		charge, taskBytes, err = mutationBytes(ctx, msg)
		if err != nil {
			if ctx.Err() != nil {
				m.mu.Unlock()
				return ctx.Err()
			}
			m.terminalErr = err
			pending := m.pending
			m.pending = nil
			m.pendingBytes = 0
			m.pendingSince = time.Time{}
			retained.IntoPoisoned()
			m.mu.Unlock()
			// The caller owns retained. Release only this consumer's queued clones.
			// An earlier active batch keeps its task ownership and may finish normally.
			for _, handle := range pending {
				handle.PoisonedRelease()
			}
			return err
		}
	}
	m.observed = msg.TimeTick()
	if len(m.pending) == 0 {
		m.pendingSince = time.Now()
	}
	m.pending = append(m.pending, pendingWALMessage{RetainedImmutableMessage: retained.Clone(), charge: charge, taskBytes: taskBytes})
	m.pendingBytes += charge
	if flush {
		m.flushThrough = msg.TimeTick()
	}
	task := m.scheduleLocked()
	m.mu.Unlock()
	m.submit(task)
	return nil
}

// isL0FlushMessage identifies explicit WAL boundaries for L0 materialization.
func isL0FlushMessage(t message.MessageType) bool {
	switch t {
	case message.MessageTypeManualFlush, message.MessageTypeFlushAll,
		message.MessageTypeDropCollection, message.MessageTypeDropPartition,
		message.MessageTypeTruncateCollection, message.MessageTypeAlterWAL, message.MessageTypeCreateSnapshot:
		return true
	default:
		return false
	}
}

func mutationBytes(ctx context.Context, msg message.ImmutableMessage) (pendingBytes, taskBytes uint64, err error) {
	err = messageutil.RangeMutationEffects(ctx, msg, func(_ int64, keys *schemapb.IDs) {
		// Keep the DELETE trigger based on encoded keys and one timestamp per key.
		encoded := uint64(proto.Size(keys))
		pendingBytes += encoded + 8*uint64(messageutil.PrimaryKeyCount(keys))
		row := deltacodec.Row{Operation: deltacodec.Delete, PrimaryKeys: keys}
		taskBytes += encoded + uint64(row.MemorySize())
	}, func(_ *messagespb.UpdateMessageHeader, body *messagespb.UpdateMessageBody) {
		row := deltacodec.Row{Operation: deltacodec.Update, PrimaryKeys: body.GetPrimaryKeys(), Assignments: body.GetAssignments()}
		size := uint64(proto.Size(body)) + uint64(row.MemorySize())
		pendingBytes += size
		taskBytes += size
	})
	if err != nil {
		return 0, 0, err
	}
	return pendingBytes, taskBytes, nil
}

// RequestPersistThrough shares the SegmentView stall/pressure contract. A batch
// may include later pending messages but never waits for additional input.
func (m *WALMaterializer) RequestPersistThrough(through uint64) {
	m.requestPersistThrough(through, false)
}

// RequestPersistThroughUnderPressure promotes persistence needed by the recovery tail.
func (m *WALMaterializer) RequestPersistThroughUnderPressure(through uint64) {
	m.requestPersistThrough(through, true)
}

func (m *WALMaterializer) requestPersistThrough(through uint64, underPressure bool) {
	m.mu.Lock()
	m.flushThrough = max(m.flushThrough, min(through, m.observed))
	if underPressure && through > m.materialized {
		m.pressureThrough = max(m.pressureThrough, min(through, m.observed))
		if m.task != nil && m.task.handles[0].Message().TimeTick() <= through {
			m.task.priority.Promote()
		}
	}
	task := m.scheduleLocked()
	m.mu.Unlock()
	m.submit(task)
}

// FlushStale is driven by one shared PChannel timer, including during silence.
func (m *WALMaterializer) FlushStale(now time.Time, maxAge time.Duration) {
	m.mu.Lock()
	if len(m.pending) > 0 && now.Sub(m.pendingSince) >= maxAge {
		m.flushThrough = max(m.flushThrough, m.pending[len(m.pending)-1].Message().TimeTick())
	}
	task := m.scheduleLocked()
	m.mu.Unlock()
	m.submit(task)
}

func (m *WALMaterializer) scheduleLocked() *walMaterializeTask {
	if m.terminalErr != nil || m.task != nil || len(m.pending) == 0 || m.runtime.Scheduler == nil {
		return nil
	}
	if m.flushThrough < m.pending[0].Message().TimeTick() && (m.maxBytes == 0 || m.pendingBytes < m.maxBytes) {
		return nil
	}
	// Every explicit WAL flush message ends a batch, including when it queues
	// behind an active task. Later mutations belong to the next batch.
	// Bound accumulated backlog independently of the flush trigger. A WAL
	// message (including a whole transaction) must fit in a single task.
	maxTaskBytes := paramtable.Get().StreamingCfg.FlushL0MaxTaskBytes.GetAsSize()
	if maxTaskBytes <= 0 {
		maxTaskBytes = 64 << 20
	}
	end := len(m.pending)
	var taskBytes uint64
	for i, handle := range m.pending {
		msg := handle.Message()
		if isL0FlushMessage(msg.MessageType()) {
			end = i + 1
			break
		}
		if i > 0 && taskBytes+handle.taskBytes > uint64(maxTaskBytes) {
			end = i
			break
		}
		taskBytes += handle.taskBytes
		m.pendingBytes -= handle.charge
	}
	handles := m.pending[:end:end]
	task := &walMaterializeTask{owner: m, handles: handles, through: handles[len(handles)-1].Message().TimeTick()}
	m.pending = m.pending[end:]
	if len(m.pending) == 0 {
		m.pending = nil
		m.pendingSince = time.Time{}
	}
	if handles[0].Message().TimeTick() <= m.pressureThrough {
		task.priority.Promote()
	}
	m.task = task
	return task
}

func (m *WALMaterializer) submit(task *walMaterializeTask) {
	if task != nil {
		task.priority.Submit(m.runtime.Scheduler, task)
	}
}

type walMaterializeTask struct {
	priority moduleapi.DataTaskPriority
	mu       sync.Mutex
	owner    *WALMaterializer
	handles  []pendingWALMessage
	through  uint64
	done     bool
	err      error
}

func (t *walMaterializeTask) Execute(ctx context.Context) error {
	if !t.owner.runtime.FlushBarrier.Allows(t.owner.vchannel, t.through) {
		return nodescheduler.ErrDelay
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return t.err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m := t.owner
	if m.earlierSegmentsFlushed != nil && !m.earlierSegmentsFlushed(t.through) {
		return nodescheduler.ErrDelay
	}
	var entries []*streamingpb.TransformLogEntry
	for _, handle := range t.handles {
		msg := handle.Message()
		// ObserveMessage retains only mutation messages and explicit flush boundaries.
		if isL0FlushMessage(msg.MessageType()) {
			continue
		}
		entry, err := messageutil.ReadTransformLogEntry(ctx, msg, messageutil.TransformEntryOption{})
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			t.poison(ctx, err)
			return err
		}
		if len(entry.GetDelete().GetBlocks()) == 0 && len(entry.GetUpdate().GetBlocks()) == 0 {
			err := merr.WrapErrDataIntegrityMsg("empty WAL mutation entry at TimeTick %d", msg.TimeTick())
			t.poison(ctx, err)
			return err
		}
		entries = append(entries, entry)
	}
	if len(entries) > 0 {
		if m.writer == nil {
			return errors.Mark(merr.WrapErrServiceInternalMsg("L0 materializer output writer is nil"), nodescheduler.ErrDelay)
		}
		if err := m.writer.Materialize(ctx, MaterializeRequest{
			VChannel: m.vchannel, TargetTimeTick: t.through,
			Entries: entries, MaxRows: m.maxRows, MaxBytes: m.maxBytes,
			PositionAt: t.positionAt, SchemaAt: m.schemaAt,
		}); err != nil {
			if errors.Is(err, merr.ErrDataIntegrity) {
				t.poison(ctx, err)
				return err
			}
			return errors.Mark(err, nodescheduler.ErrDelay)
		}
	}
	// Install dirty metadata outside the buffer lock, before any handle can
	// complete. The publisher saves that snapshot before the global checkpoint.
	if m.onMaterialized != nil {
		m.onMaterialized(t.through)
	}
	m.mu.Lock()
	m.materialized = t.through
	m.task = nil
	next := m.scheduleLocked()
	m.mu.Unlock()
	t.done = true
	for _, handle := range t.handles {
		handle.Release()
	}
	t.handles = nil
	m.submit(next)
	return nil
}

// Handles are ordered by TimeTick and remain pinned until Materialize returns.
func (t *walMaterializeTask) positionAt(tt uint64) *msgpb.MsgPosition {
	i := sort.Search(len(t.handles), func(i int) bool { return t.handles[i].Message().TimeTick() >= tt })
	if i == len(t.handles) {
		return nil
	}
	msg := t.handles[i].Message()
	if msg.TimeTick() != tt || isL0FlushMessage(msg.MessageType()) {
		return nil
	}
	return utility.NewMessagePosition(msg, t.owner.vchannel)
}

// poison terminates the materializer without completing its WAL prefix.
// Recovery replays those messages; poison is only local state.
func (t *walMaterializeTask) poison(ctx context.Context, err error) {
	m := t.owner
	m.mu.Lock()
	m.terminalErr = err
	pending := m.pending
	m.pending = nil
	m.pendingBytes = 0
	m.pendingSince = time.Time{}
	m.task = nil
	m.mu.Unlock()

	t.done = true
	t.err = err
	for _, handle := range t.handles {
		handle.PoisonedRelease()
	}
	t.handles = nil
	for _, handle := range pending {
		handle.PoisonedRelease()
	}
	mlog.Warn(ctx, "L0 materializer terminated, poisoned pending messages",
		mlog.String("vchannel", m.vchannel), mlog.Err(err))
}
