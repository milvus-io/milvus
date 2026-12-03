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

package compaction

import (
	"cmp"
	"slices"

	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// CreateTs records admission order independently of queue priority or the order
// in which a restart loads trigger records. Older tasks may only have StartTime.
func admissionOrder(a, b *datapb.CompactionTask) int {
	stamp := func(t *datapb.CompactionTask) uint64 {
		if t.GetCreateTs() == 0 {
			return tsoutil.ComposeTS(t.GetStartTime()*1000, 0)
		}
		return t.GetCreateTs()
	}
	if n := cmp.Compare(stamp(a), stamp(b)); n != 0 {
		return n
	}
	return cmp.Compare(a.GetPlanID(), b.GetPlanID())
}

type clusterWaiters struct {
	byLabel     map[string]*datapb.CompactionTask
	byChannel   map[string]*datapb.CompactionTask
	l0ByChannel map[string]*datapb.CompactionTask
	childInputs map[int64]string
	contenders  []*Item[ctask.CompactionTask]
}

func (q *CompactionQueue) clusterWaiters() (int, *clusterWaiters) {
	q.lock.RLock()
	defer q.lock.RUnlock()
	if q.queuedProducers == 0 && len(q.queuedL0) == 0 {
		return len(q.pq), nil
	}
	w := &clusterWaiters{
		byLabel:     make(map[string]*datapb.CompactionTask),
		byChannel:   make(map[string]*datapb.CompactionTask),
		l0ByChannel: make(map[string]*datapb.CompactionTask),
		childInputs: make(map[int64]string),
	}
	earliest := func(m map[string]*datapb.CompactionTask, key string, p *datapb.CompactionTask) {
		if old := m[key]; old == nil || admissionOrder(p, old) < 0 {
			m[key] = p
		}
	}
	for _, item := range q.pq {
		t := item.value
		p := t.GetTaskProto()
		switch {
		case clusterProducer(p):
			w.contenders = append(w.contenders, item)
			earliest(w.byLabel, t.GetLabel(), p)
			earliest(w.byChannel, p.GetChannel(), p)
		case ctask.IsL0Compaction(p.GetType()):
			w.contenders = append(w.contenders, item)
			earliest(w.l0ByChannel, p.GetChannel(), p)
		}
	}
	return len(q.pq), w
}

// A high-priority arrival can take the place of a snapshot item in the heap.
// After the normal batch, still examine every producer and L0 that was waiting
// at its start, so a stream of arrivals cannot displace it on every tick.
func (w *clusterWaiters) dequeue(q *CompactionQueue, limitReached bool) (ctask.CompactionTask, error) {
	if w == nil || !limitReached {
		return q.Dequeue()
	}
	q.lock.Lock()
	defer q.lock.Unlock()
	for len(w.contenders) > 0 {
		last := len(w.contenders) - 1
		item := w.contenders[last]
		w.contenders = w.contenders[:last]
		if item.index >= 0 {
			return q.removeAt(item.index), nil
		}
	}
	return nil, errNoSuchElement
}

func (w *clusterWaiters) rememberDependencies(t ctask.CompactionTask) {
	channel := t.GetTaskProto().GetChannel()
	if w == nil || (w.byChannel[channel] == nil && w.l0ByChannel[channel] == nil) || clusterProducer(t.GetTaskProto()) {
		return
	}
	// An executing ordinary producer may itself be waiting for staged outputs
	// to be sorted before commit (legacy Clustering also uses TmpSegments).
	for _, id := range t.GetTaskProto().GetTmpSegments() {
		w.childInputs[id] = t.GetLabel()
	}
	for _, id := range t.GetTaskProto().GetResultSegments() {
		w.childInputs[id] = t.GetLabel()
	}
}

func (w *clusterWaiters) mustWait(t ctask.CompactionTask, privateSort bool) bool {
	if w == nil || privateSort {
		return false
	}
	p := t.GetTaskProto()
	if isClusterMaintenance(p) {
		// Zero-segment ClusterMaintenanceCompaction is independent of L0 and
		// ordinary segment compactions; exclusive TopologyReplace is enforced
		// via owners[label] in schedule().
		return false
	}
	channelProducer := w.byChannel[p.GetChannel()]
	if ctask.IsL0Compaction(p.GetType()) {
		return channelProducer != nil && admissionOrder(channelProducer, p) < 0
	}
	if p.GetType() == datapb.CompactionType_SortCompaction && len(p.GetInputSegments()) == 1 {
		if label, child := w.childInputs[p.GetInputSegments()[0]]; child && label == t.GetLabel() {
			return false
		}
	}
	// L0 requires the entire channel. Pause new concurrent AssignOnly shuffles
	// whenever an L0 task is queued on this channel so in-flight shuffles and
	// their private Sorts drain and L0 is never starved.
	if l0 := w.l0ByChannel[p.GetChannel()]; l0 != nil {
		if isConcurrentClusterShuffle(p) {
			return true
		}
		if channelProducer != nil && admissionOrder(l0, p) < 0 {
			return true
		}
	}
	if channelProducer == nil {
		return false
	}
	waiter := w.byLabel[t.GetLabel()]
	return waiter != nil && admissionOrder(waiter, p) < 0
}

// A full queue of deferred ordinary work must leave room for the child Sort
// that lets an already executing writer finish and yield to a waiting producer.
func (c *Inspector) requiredPendingSort(p *datapb.CompactionTask) bool {
	if p.GetType() != datapb.CompactionType_SortCompaction || len(p.GetInputSegments()) != 1 {
		return false
	}
	if p.GetClusterOwnerPlanId() > 0 {
		return c.pendingClusterSort(p)
	}
	if !c.queueTasks.waitingProducerOnFullChannel(p.GetChannel()) {
		return false
	}
	input := p.GetInputSegments()[0]
	c.executingGuard.RLock()
	defer c.executingGuard.RUnlock()
	for _, t := range c.executingTasks {
		parent := t.GetTaskProto()
		if !clusterProducer(parent) && parent.GetPartitionID() == p.GetPartitionID() && parent.GetChannel() == p.GetChannel() &&
			(slices.Contains(parent.GetTmpSegments(), input) || slices.Contains(parent.GetResultSegments(), input)) {
			return true
		}
	}
	return false
}

func (q *CompactionQueue) waitingProducerOnFullChannel(channel string) bool {
	q.lock.RLock()
	defer q.lock.RUnlock()
	if q.queuedProducers == 0 || q.capacity <= 0 || len(q.pq)+q.reserved < q.capacity {
		return false
	}
	for _, item := range q.pq {
		p := item.value.GetTaskProto()
		if clusterProducer(p) && p.GetChannel() == channel {
			return true
		}
	}
	return false
}

// An empty channel asks whether any exclusive producer exists, before an
// automatic trigger has enumerated the channels with enough delete logs.
func (c *Inspector) canPlanL0AtCapacity(channel string) bool {
	matches := func(ch string) bool { return channel == "" || ch == channel }
	c.queueTasks.lock.RLock()
	if channel != "" && (c.queueTasks.queuedL0[channel] > 0 || c.queueTasks.reservedL0[channel]) {
		c.queueTasks.lock.RUnlock()
		return false
	}
	if c.queueTasks.queuedProducers > 0 {
		for _, item := range c.queueTasks.pq {
			if p := item.value.GetTaskProto(); clusterProducer(p) && matches(p.GetChannel()) {
				c.queueTasks.lock.RUnlock()
				return true
			}
		}
	}
	c.queueTasks.lock.RUnlock()
	for _, owner := range c.durableClusterOwners() {
		if matches(owner.Channel) {
			return true
		}
	}
	for _, owner := range c.durableClusterShuffleOwners() {
		if matches(owner.Channel) {
			return true
		}
	}
	c.executingGuard.RLock()
	defer c.executingGuard.RUnlock()
	for _, job := range c.executingTasks {
		if p := job.GetTaskProto(); isGlobalClusteringTask(p) && matches(p.GetChannel()) {
			return true
		}
	}
	return false
}
