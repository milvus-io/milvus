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

package cluster

import (
	context "context"
	"strconv"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/milvus-io/milvus/pkg/v2/log"
	"github.com/milvus-io/milvus/pkg/v2/util/conc"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

const (
	defaultSessionProbeCooldown = time.Second
	defaultSessionProbeTimeout  = 5 * time.Second
)

// Manager is the interface for worker manager.
type Manager interface {
	GetWorker(ctx context.Context, nodeID int64) (Worker, error)
	GetAllWorkers() []Worker
}

// WorkerSessionChecker verifies whether a remote worker's etcd session still exists.
// It returns (false, nil) only when the session is confirmed absent; any lookup
// failure must return a non-nil error so transient errors do not evict a live worker.
type WorkerSessionChecker func(ctx context.Context, nodeID int64) (exists bool, err error)

// WorkerOfflineNotifier handles dead-worker eviction and asynchronous session probing.
type WorkerOfflineNotifier interface {
	RemoveWorker(nodeID int64)
	ProbeWorkerOffline(nodeID int64, key any, onOffline func(nodeID int64))
}

// ManagerOption configures optional behavior on grpcWorkerManager.
type ManagerOption func(*grpcWorkerManager)

// WithLocalNodeID marks the local QueryNode ID so it is never evicted or probed as a remote worker.
func WithLocalNodeID(nodeID int64) ManagerOption {
	return func(m *grpcWorkerManager) {
		m.localNodeID = nodeID
		m.hasLocalNode = true
	}
}

// WithSessionChecker enables asynchronous, rate-limited session probing for remote workers.
func WithSessionChecker(ctx context.Context, checker WorkerSessionChecker, cooldown, timeout time.Duration) ManagerOption {
	return func(m *grpcWorkerManager) {
		if ctx == nil {
			ctx = context.Background()
		}
		if cooldown <= 0 {
			cooldown = defaultSessionProbeCooldown
		}
		if timeout <= 0 {
			timeout = defaultSessionProbeTimeout
		}
		m.probeCtx = ctx
		m.sessionChecker = checker
		m.probeCooldown = cooldown
		m.probeTimeout = timeout
	}
}

// WorkerBuilder is function alias to build a worker from NodeID
type WorkerBuilder func(ctx context.Context, nodeID int64) (Worker, error)

type workerProbeState struct {
	inFlight    bool
	lastCheck   time.Time
	lastOffline bool
	callbacks   map[any]func(int64)
}

type grpcWorkerManager struct {
	workers *typeutil.ConcurrentMap[int64, Worker]
	builder WorkerBuilder
	sf      conc.Singleflight[Worker] // singleflight.Group

	stateMu      sync.Mutex
	workerEpochs map[int64]uint64

	localNodeID  int64
	hasLocalNode bool

	probeCtx       context.Context
	sessionChecker WorkerSessionChecker
	probeCooldown  time.Duration
	probeTimeout   time.Duration
	now            func() time.Time

	probeMu sync.Mutex
	probes  map[int64]*workerProbeState
}

var _ WorkerOfflineNotifier = (*grpcWorkerManager)(nil)

func (m *grpcWorkerManager) workerEpoch(nodeID int64) uint64 {
	m.stateMu.Lock()
	defer m.stateMu.Unlock()
	return m.workerEpochs[nodeID]
}

// GetWorker returns worker with specified nodeID.
func (m *grpcWorkerManager) GetWorker(ctx context.Context, nodeID int64) (Worker, error) {
	worker, ok := m.workers.Get(nodeID)
	var err error
	if !ok {
		worker, err, _ = m.sf.Do(strconv.FormatInt(nodeID, 10), func() (Worker, error) {
			if existing, ok := m.workers.Get(nodeID); ok {
				return existing, nil
			}
			epoch := m.workerEpoch(nodeID)
			worker, err = m.builder(ctx, nodeID)
			if err != nil {
				log.Warn("failed to build worker",
					zap.Int64("nodeID", nodeID),
					zap.Error(err),
				)
				return nil, err
			}
			m.stateMu.Lock()
			if m.workerEpochs[nodeID] != epoch {
				m.stateMu.Unlock()
				worker.Stop()
				return nil, merr.WrapErrNodeNotFound(nodeID, "worker evicted while building")
			}
			old, exist := m.workers.GetOrInsert(nodeID, worker)
			m.stateMu.Unlock()
			m.probeMu.Lock()
			if ps := m.probes[nodeID]; ps != nil {
				ps.lastOffline = false
			}
			m.probeMu.Unlock()
			if exist {
				worker.Stop()
				worker = old
			}
			return worker, nil
		})
		if err != nil {
			return nil, err
		}
	}
	if !worker.IsHealthy() {
		// TODO wrap error
		return nil, merr.WrapErrNodeNotAvailable(nodeID, "node is not healthy")
	}
	return worker, nil
}

// RemoveWorker evicts and stops the cached remote worker for nodeID.
func (m *grpcWorkerManager) RemoveWorker(nodeID int64) {
	if m.hasLocalNode && nodeID == m.localNodeID {
		return
	}
	m.stateMu.Lock()
	m.workerEpochs[nodeID]++
	worker, ok := m.workers.GetAndRemove(nodeID)
	m.stateMu.Unlock()
	if ok {
		go worker.Stop()
	}
}

// ProbeWorkerOffline triggers a deduplicated, cooldown-bounded async session check for nodeID.
// When the session is confirmed absent, the cached worker is evicted and all registered
// callbacks for nodeID are invoked.
func (m *grpcWorkerManager) ProbeWorkerOffline(nodeID int64, key any, onOffline func(nodeID int64)) {
	if m.sessionChecker == nil || nodeID <= 0 || (m.hasLocalNode && nodeID == m.localNodeID) {
		return
	}
	if m.probeCtx.Err() != nil {
		return
	}

	m.probeMu.Lock()
	ps := m.probes[nodeID]
	if ps == nil {
		ps = &workerProbeState{}
		m.probes[nodeID] = ps
	}
	if ps.inFlight {
		if onOffline != nil {
			if ps.callbacks == nil {
				ps.callbacks = make(map[any]func(int64))
			}
			ps.callbacks[key] = onOffline
		}
		m.probeMu.Unlock()
		return
	}
	if !ps.lastCheck.IsZero() && m.now().Sub(ps.lastCheck) < m.probeCooldown {
		cachedOffline := ps.lastOffline
		m.probeMu.Unlock()
		if cachedOffline && onOffline != nil {
			onOffline(nodeID)
		}
		return
	}
	ps.inFlight = true
	ps.lastOffline = false
	if onOffline != nil {
		ps.callbacks = map[any]func(int64){key: onOffline}
	}
	m.probeMu.Unlock()

	go m.runSessionProbe(nodeID)
}

func (m *grpcWorkerManager) runSessionProbe(nodeID int64) {
	probeCtx, cancel := context.WithTimeout(m.probeCtx, m.probeTimeout)
	defer cancel()

	exists, err := m.sessionChecker(probeCtx, nodeID)
	offline := err == nil && !exists
	if offline {
		log.Ctx(probeCtx).Warn("worker session not found, evicting worker",
			zap.Int64("nodeID", nodeID),
		)
		m.RemoveWorker(nodeID)
	} else if err != nil {
		log.Ctx(probeCtx).Warn("async worker session probe failed",
			zap.Int64("nodeID", nodeID),
			zap.Error(err),
		)
	}

	m.probeMu.Lock()
	ps := m.probes[nodeID]
	var callbacks map[any]func(int64)
	if ps != nil {
		ps.inFlight = false
		ps.lastCheck = m.now()
		ps.lastOffline = offline
		callbacks = ps.callbacks
		ps.callbacks = nil
	}
	m.probeMu.Unlock()

	if !offline {
		return
	}
	for _, cb := range callbacks {
		cb(nodeID)
	}
}

func (m *grpcWorkerManager) GetAllWorkers() []Worker {
	return m.workers.Values()
}

func NewWorkerManager(builder WorkerBuilder, opts ...ManagerOption) Manager {
	m := &grpcWorkerManager{
		workers:       typeutil.NewConcurrentMap[int64, Worker](),
		builder:       builder,
		workerEpochs:  make(map[int64]uint64),
		probeCtx:      context.Background(),
		probeCooldown: defaultSessionProbeCooldown,
		probeTimeout:  defaultSessionProbeTimeout,
		now:           time.Now,
		probes:        make(map[int64]*workerProbeState),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	return m
}
