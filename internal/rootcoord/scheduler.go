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

package rootcoord

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/tso"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
)

type IScheduler interface {
	Start()
	Stop()
	AddTask(t task) error
}

type scheduler struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	idAllocator  allocator.Interface
	tsoAllocator tso.Allocator

	taskChan chan task

	lock sync.Mutex

	clusterLock    *lock.KeyLock[string]
	databaseLock   *lock.KeyLock[string]
	collectionLock *lock.KeyLock[string]
	lockMapping    map[LockLevel]*lock.KeyLock[string]
}

func newScheduler(ctx context.Context, idAllocator allocator.Interface, tsoAllocator tso.Allocator) *scheduler {
	ctx1, cancel := context.WithCancel(ctx)
	// TODO
	n := 1024 * 10
	s := &scheduler{
		ctx:            ctx1,
		cancel:         cancel,
		idAllocator:    idAllocator,
		tsoAllocator:   tsoAllocator,
		taskChan:       make(chan task, n),
		clusterLock:    lock.NewKeyLock[string](),
		databaseLock:   lock.NewKeyLock[string](),
		collectionLock: lock.NewKeyLock[string](),
	}
	s.lockMapping = map[LockLevel]*lock.KeyLock[string]{
		ClusterLock:    s.clusterLock,
		DatabaseLock:   s.databaseLock,
		CollectionLock: s.collectionLock,
	}
	return s
}

func (s *scheduler) Start() {
	s.wg.Add(1)
	go s.taskLoop()
}

func (s *scheduler) Stop() {
	s.cancel()
	s.wg.Wait()
}

func (s *scheduler) execute(task task) {
	task.SetInQueueDuration()
	if err := task.Prepare(task.GetCtx()); err != nil {
		task.NotifyDone(err)
		return
	}
	err := task.Execute(task.GetCtx())
	task.NotifyDone(err)
}

func (s *scheduler) taskLoop() {
	defer s.wg.Done()
	for {
		select {
		case <-s.ctx.Done():
			return
		case task := <-s.taskChan:
			s.execute(task)
		}
	}
}

func (s *scheduler) setID(task task) error {
	id, err := s.idAllocator.AllocOne()
	if err != nil {
		return err
	}
	task.SetID(id)
	return nil
}

func (s *scheduler) setTs(task task) error {
	ts, err := s.tsoAllocator.GenerateTSO(1)
	if err != nil {
		return err
	}
	task.SetTs(ts)
	return nil
}

func (s *scheduler) enqueue(task task) {
	s.taskChan <- task
}

func (s *scheduler) AddTask(task task) error {
	if Params.RootCoordCfg.UseLockScheduler.GetAsBool() {
		lockKey := task.GetLockerKey()
		if lockKey != nil {
			return s.executeTaskWithLock(task, lockKey)
		}
	}

	// make sure that setting ts and enqueue is atomic.
	s.lock.Lock()
	defer s.lock.Unlock()

	if err := s.setID(task); err != nil {
		return err
	}
	if err := s.setTs(task); err != nil {
		return err
	}
	s.enqueue(task)
	return nil
}

func (s *scheduler) executeTaskWithLock(task task, lockerKey LockerKey) error {
	if lockerKey == nil {
		if err := s.setID(task); err != nil {
			return err
		}
		s.lock.Lock()
		if err := s.setTs(task); err != nil {
			s.lock.Unlock()
			return err
		}
		s.lock.Unlock()
		s.execute(task)
		return nil
	}
	taskLock := s.lockMapping[lockerKey.Level()]
	if lockerKey.IsWLock() {
		taskLock.Lock(lockerKey.LockKey())
		defer taskLock.Unlock(lockerKey.LockKey())
	} else {
		taskLock.RLock(lockerKey.LockKey())
		defer taskLock.RUnlock(lockerKey.LockKey())
	}
	return s.executeTaskWithLock(task, lockerKey.Next())
}
