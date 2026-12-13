package walsummary

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

// Run polls the completed WAL TimeTick that needs Summary persistence under
// tail pressure. A zero target means no pressure flush is needed this round.
// materializationMaxAge only controls Delete consumption.
func (m *Manager) Run(ctx context.Context, materializationMaxAge time.Duration, pressureTarget func() uint64) {
	interval := time.Second
	if materializationMaxAge > 0 && materializationMaxAge < interval {
		interval = materializationMaxAge
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			if pressureTarget != nil {
				m.flushBacklog(ctx, pressureTarget())
			}
			m.requestMaterializationBacklog(ctx, now, materializationMaxAge)
		}
	}
}

func (m *Manager) flushBacklog(ctx context.Context, target uint64) {
	if target == 0 {
		return
	}
	m.mu.Lock()
	target = min(target, m.lastObserved)
	if m.terminalErr != nil || target <= m.lastAcked {
		m.mu.Unlock()
		return
	}
	m.pressureThrough = max(m.pressureThrough, target)
	// A flush marker observed after a seal extends what the upload and first
	// manifest can acknowledge without changing the chunk's stored coverage.
	coveredThrough := max(m.sealedThrough, m.uploadedFlushThrough)
	if n := len(m.pendingSealed); n > 0 {
		coveredThrough = max(coveredThrough, m.pendingSealed[n-1].flushThrough)
	}
	var err error
	if target > coveredThrough {
		_, err = m.sealLocked()
	}
	failed := err != nil && m.setTerminalErrorLocked(err)
	m.mu.Unlock()
	if failed {
		m.reportTerminalError(ctx, err)
		return
	}
	m.scheduleWrite()
	m.scheduleManifest()
}

// InitLastAcked seeds the already published global checkpoint's logical frontier.
func (m *Manager) InitLastAcked(timetick uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.advanceLastAckedLocked(timetick)
	if m.manifest.Coverage == nil && len(m.pendingSealed) == 0 {
		// Physical replay may overlap the published checkpoint. These records
		// predate Summary's initial coverage and must not enter its first chunk.
		m.sealedThrough = max(m.sealedThrough, timetick)
		m.restoredTimeTick = max(m.restoredTimeTick, timetick)
	}
}

// LastAcked is a logical confirmation frontier, never a physical replay position.
func (m *Manager) LastAcked() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lastAcked
}

func (m *Manager) advanceLastAckedLocked(timetick uint64) {
	if m.terminalErr == nil {
		m.lastAcked = max(m.lastAcked, timetick)
	}
}

func (m *Manager) refreshLastAckedLocked() {
	// Current-term data is discoverable only after its first manifest PUT.
	if m.manifestPublished {
		m.advanceLastAckedLocked(max(m.manifest.GetCoverage().GetEndTimeTick(), m.uploadedFlushThrough))
	}
	// Non-record messages need no new object. But a first-term unpublished
	// chunk must still pin confirmation even after leaving pendingSealed.
	if len(m.pending) == 0 && len(m.pendingSealed) == 0 &&
		(m.manifestPublished || m.manifest.GetCoverage() == nil || m.manifest.GetCoverage().GetTerm() != m.cfg.Term) {
		m.advanceLastAckedLocked(m.lastObserved)
	}
}

// RequestFlushThrough schedules progress through the observed position.
func (m *Manager) RequestFlushThrough(timetick uint64) {
	m.mu.Lock()
	covered := timetick <= m.lastAcked
	seal := timetick > m.pendingFlushTimeTick
	m.mu.Unlock()
	if !covered && seal {
		m.seal()
	}
	m.scheduleWrite()
	m.scheduleManifest()
}

func (m *Manager) requestSeal() {
	m.seal()
	m.scheduleWrite()
}

func (m *Manager) scheduleWrite() {
	m.mu.Lock()
	if m.terminalErr != nil || m.cfg.Runtime.Scheduler == nil {
		m.mu.Unlock()
		return
	}
	var tasks []*chunkWriteTask
	coveredThrough := max(m.manifest.GetCoverage().GetEndTimeTick(), m.uploadedFlushThrough)
	for _, sc := range m.pendingSealed {
		if sc.task == nil {
			sc.task = &chunkWriteTask{manager: m, chunk: sc}
			tasks = append(tasks, sc.task)
		}
		if coveredThrough < m.pressureThrough {
			sc.task.priority.Promote()
		}
		coveredThrough = max(coveredThrough, sc.Coverage.End, sc.flushThrough)
	}
	m.mu.Unlock()
	for _, task := range tasks {
		task.priority.Submit(m.cfg.Runtime.Scheduler, task)
	}
}

func (m *Manager) scheduleManifest() {
	m.mu.Lock()
	if m.terminalErr != nil || m.cfg.Runtime.Scheduler == nil || m.manifestVersion == m.publishedVersion {
		m.mu.Unlock()
		return
	}
	active := m.manifestTask != nil && !m.manifestTask.Done()
	if !active {
		m.manifestTask = &manifestWriteTask{manager: m}
	}
	task := m.manifestTask
	if m.lastAcked < m.pressureThrough {
		task.priority.Promote()
	}
	m.mu.Unlock()
	if !active {
		task.priority.Submit(m.cfg.Runtime.Scheduler, task)
	}
}

// HasPendingWork includes publication-only work, even without another chunk.
func (m *Manager) HasPendingWork() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.pending) > 0 || len(m.pendingSealed) > 0 || m.manifestVersion != m.publishedVersion ||
		(m.manifestTask != nil && !m.manifestTask.Done()) || (m.gcTask != nil && !m.gcTask.Done()) || (m.orphanGCTask != nil && !m.orphanGCTask.Done())
}

func (m *Manager) taskError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if !errors.Is(err, ErrStoreCorrupted) {
		return errors.Mark(err, nodescheduler.ErrDelay)
	}
	m.mu.Lock()
	failed := m.setTerminalErrorLocked(err)
	m.mu.Unlock()
	if failed {
		m.reportTerminalError(ctx, err)
	}
	return err
}

func (m *Manager) setTerminalErrorLocked(err error) bool {
	if m.terminalErr != nil {
		return false
	}
	m.terminalErr = err
	for _, subscribers := range m.transformSubscribers {
		for sub := range subscribers {
			sub.stream.cancel(err)
		}
	}
	m.notifyReadersLocked()
	m.notifyAllTransformsLocked()
	return true
}

func (m *Manager) reportTerminalError(ctx context.Context, err error) {
	if m.cfg.Logger != nil {
		m.cfg.Logger.Error(ctx, "summary persistence failed", mlog.Err(err))
	}
	if m.cfg.OnFatal != nil {
		m.cfg.OnFatal(err)
	}
}

type chunkWriteTask struct {
	priority moduleapi.DataTaskPriority
	manager  *Manager
	chunk    *SealedChunk
	done     atomic.Bool
}

func (t *chunkWriteTask) Done() bool { return t.done.Load() }
func (t *chunkWriteTask) Execute(ctx context.Context) error {
	if t.Done() {
		return nil
	}
	if err := t.manager.writeChunk(ctx, t.chunk); err != nil {
		if errors.Is(err, ErrStoreCorrupted) {
			t.done.Store(true)
		}
		return t.manager.taskError(ctx, err)
	}
	t.done.Store(true)
	return nil
}

type manifestWriteTask struct {
	priority moduleapi.DataTaskPriority
	manager  *Manager
	done     atomic.Bool
}

func (t *manifestWriteTask) Done() bool { return t.done.Load() }
func (t *manifestWriteTask) Execute(ctx context.Context) (err error) {
	m := t.manager
	// Report terminal errors only after releasing publication and state locks.
	defer func() {
		if err != nil && !errors.Is(err, nodescheduler.ErrDelay) {
			err = m.taskError(ctx, err)
		}
	}()
	if !m.publishMu.TryLock() {
		return nodescheduler.ErrDelay
	}
	defer m.publishMu.Unlock()
	if t.Done() {
		return nil
	}
	m.mu.Lock()
	if m.terminalErr != nil {
		err := m.terminalErr
		t.done.Store(true)
		m.mu.Unlock()
		return err
	}
	version := m.manifestVersion
	dirty := version != m.publishedVersion
	snapshot := proto.Clone(m.manifest).(*streamingpb.PChannelSummaryManifest)
	m.mu.Unlock()
	if dirty {
		if err := m.cfg.Store.WriteManifest(ctx, snapshot); err != nil {
			if errors.Is(err, ErrStoreCorrupted) {
				t.done.Store(true)
			}
			return err
		}
		m.mu.Lock()
		m.publishedVersion = version
		m.manifestPublished = true
		m.refreshLastAckedLocked()
		m.mu.Unlock()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.manifestVersion != m.publishedVersion {
		// Yield between snapshots so a steady upload stream cannot monopolize
		// this worker and the publication mutex indefinitely.
		return nodescheduler.ErrDelay
	}
	t.done.Store(true)
	return nil
}

var (
	_ nodescheduler.Task = (*chunkWriteTask)(nil)
	_ nodescheduler.Task = (*manifestWriteTask)(nil)
)
