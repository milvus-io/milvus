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

package segcore

/*
#cgo pkg-config: milvus_core

#include "segcore/segment_c.h"
*/
import "C"

import (
	"context"
	"sync"
	"unsafe"
)

// CancellationGuard manages a C cancellation source with proper lifecycle management.
// It registers cancellation via context.AfterFunc, eliminating the per-guard done
// channel and avoiding per-call watcher goroutines on standard uncanceled contexts
// while synchronizing cleanup to prevent use-after-free and double-free issues.
type CancellationGuard struct {
	mu       sync.Mutex
	source   C.CLoadCancellationSource
	stop     func() bool
	released bool
}

// NewCancellationGuard creates a new CancellationGuard that monitors the provided
// context for cancellation and propagates it to the C layer.
func NewCancellationGuard(ctx context.Context) *CancellationGuard {
	source := C.NewLoadCancellationSource()
	guard := &CancellationGuard{
		source: source,
	}
	if ctx != nil {
		if ctx.Err() != nil {
			C.CancelLoadCancellationSource(source)
		} else {
			guard.stop = context.AfterFunc(ctx, func() {
				guard.mu.Lock()
				defer guard.mu.Unlock()
				if !guard.released {
					C.CancelLoadCancellationSource(guard.source)
				}
			})
		}
	}
	return guard
}

// Source returns the underlying C cancellation source handle.
func (g *CancellationGuard) Source() unsafe.Pointer {
	return unsafe.Pointer(g.source)
}

// Close releases the cancellation guard resources.
// Close is idempotent and synchronizes with any in-flight cancellation callback
// before releasing the C resources, preventing use-after-free and double-free.
func (g *CancellationGuard) Close() {
	if g.stop != nil {
		g.stop()
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.released {
		return
	}
	g.released = true
	C.ReleaseLoadCancellationSource(g.source)
}
