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

package state

import (
	"context"
	"sync"
)

// ReadGate orders segment reads (search, retrieve) against an update that
// needs the exclusive segment lock in segcore, such as attaching an index to a
// sealed segment that is already serving.
//
// The segcore lock is a std::shared_mutex, which prefers readers on glibc: a
// waiting writer does not stop new readers, so reads that overlap in time keep
// the writer waiting for as long as they keep coming. ReadGate prefers the
// writer instead. Once a writer waits, new readers wait outside segcore, the
// readers already inside finish, and the writer goes in.
//
// A read takes the gate once, around its whole segcore call, never nested, so
// a waiting writer cannot block a reader that already holds the gate.
//
// The zero value is ready to use.
type ReadGate struct {
	mu      sync.Mutex
	readers int
	// writers counts the writers that wait or run.
	writers int
	// writing is true while one writer runs.
	writing bool
	// changed is closed, and dropped, on every change that may let a waiter
	// go. It is created when the first waiter needs it.
	changed chan struct{}
}

func (g *ReadGate) waitChanLocked() chan struct{} {
	if g.changed == nil {
		g.changed = make(chan struct{})
	}
	return g.changed
}

func (g *ReadGate) notifyLocked() {
	if g.changed != nil {
		close(g.changed)
		g.changed = nil
	}
}

// RLock admits a reader. It waits while a writer waits or runs, and returns
// the context error if ctx is done first.
func (g *ReadGate) RLock(ctx context.Context) error {
	g.mu.Lock()
	for g.writers > 0 {
		changed := g.waitChanLocked()
		g.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
		g.mu.Lock()
	}
	g.readers++
	g.mu.Unlock()
	return nil
}

// RUnlock releases a reader admitted by RLock.
func (g *ReadGate) RUnlock() {
	g.mu.Lock()
	g.readers--
	if g.readers == 0 {
		g.notifyLocked()
	}
	g.mu.Unlock()
}

// Lock admits a writer after the admitted readers and any running writer are
// done. New readers wait from the moment Lock is called.
func (g *ReadGate) Lock() {
	g.mu.Lock()
	g.writers++
	for g.readers > 0 || g.writing {
		changed := g.waitChanLocked()
		g.mu.Unlock()
		<-changed
		g.mu.Lock()
	}
	g.writing = true
	g.mu.Unlock()
}

// Unlock releases a writer admitted by Lock.
func (g *ReadGate) Unlock() {
	g.mu.Lock()
	g.writing = false
	g.writers--
	g.notifyLocked()
	g.mu.Unlock()
}
