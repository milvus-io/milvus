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

package dag

import (
	"reflect"
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// WakeableStream handles have pointer identity. Close must be idempotent,
// safe concurrently with the sole receiver, and wake a blocked Recv even
// when Recv does not observe context cancellation. Until publication the
// source owns cleanup, including partially opened streams.
type WakeableStream interface {
	Close() error
}

// Check a materialized type once, including containers and recursive
// envelopes. Do not walk payload values on the scheduler's hot path.
var streamTypes sync.Map // reflect.Type -> bool

func containsStream(typ reflect.Type) bool {
	if found, ok := streamTypes.Load(typ); ok {
		return found.(bool)
	}
	seen := make(map[reflect.Type]bool)
	var visit func(reflect.Type) bool
	visit = func(t reflect.Type) bool {
		if seen[t] {
			return false
		}
		seen[t] = true
		if t.Implements(reflect.TypeFor[WakeableStream]()) {
			return true
		}
		switch t.Kind() {
		case reflect.Pointer, reflect.Slice, reflect.Array:
			return visit(t.Elem())
		case reflect.Map:
			return visit(t.Key()) || visit(t.Elem())
		case reflect.Struct:
			for i := range t.NumField() {
				if visit(t.Field(i).Type) {
					return true
				}
			}
		}
		return false
	}
	found := visit(typ)
	streamTypes.Store(typ, found)
	return found
}

// A materialized interface can conceal a concrete envelope that Build
// could not inspect. Check its dynamic type without traversing row data.
// This intentionally does not walk elements inside interface-typed containers
// (such as []any); node authors must follow the OutputMaterialized contract
// and never embed a WakeableStream in an untyped container.
func (v *vertex) hidesStream(output any) bool {
	return v.mode == OutputMaterialized && v.typ.Kind() == reflect.Interface &&
		output != nil && containsStream(reflect.TypeOf(output))
}

type trackedStream struct {
	stream WakeableStream
	once   sync.Once
}

type streamTracker struct {
	mu       sync.Mutex
	streams  map[WakeableStream]*trackedStream
	closing  bool
	closeWg  sync.WaitGroup
	closeErr error
}

// register takes ownership even if the producer failed or violated its mode.
// Returning the same handle twice would implicitly transfer a live stream.
func (t *streamTracker) register(output any, mode OutputMode, action StepAction) error {
	stream, ok := output.(WakeableStream)
	if !ok {
		return nil
	}
	value := reflect.ValueOf(stream)
	if value.Kind() == reflect.Pointer && value.IsNil() {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	handle := &trackedStream{stream: stream}
	if value.Kind() != reflect.Pointer {
		t.startClose(handle)
		return merr.WrapErrServiceInternalMsg("dag: stream %T has no pointer identity", stream)
	}
	if t.streams == nil {
		t.streams = make(map[WakeableStream]*trackedStream)
	}
	if t.streams[stream] != nil {
		return merr.WrapErrServiceInternalMsg("dag: stream %T published more than once", stream)
	}
	t.streams[stream] = handle
	if t.closing {
		t.startClose(handle)
	}
	if mode != OutputStream || action == ActionSkip {
		return merr.WrapErrServiceInternalMsg("dag: cannot materialize or bypass a stream")
	}
	return nil
}

// closeAll starts every wakeup before waiting for anything. Close may itself
// wait for the receiver, or for another stream's receiver to exit.
func (t *streamTracker) closeAll() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closing = true
	for _, handle := range t.streams {
		t.startClose(handle)
	}
}

func (t *streamTracker) startClose(handle *trackedStream) {
	handle.once.Do(func() {
		t.closeWg.Add(1)
		go func() {
			defer t.closeWg.Done()
			var err error
			defer func() {
				if p := recover(); p != nil {
					err = merr.WrapErrServiceInternalMsg("dag: stream close panicked: %v", p)
				}
				if err != nil {
					t.mu.Lock()
					defer t.mu.Unlock()
					if t.closeErr == nil {
						t.closeErr = err
					}
				}
			}()
			err = handle.stream.Close()
		}()
	})
}

// wait is called after the last producer has reported, so no Add can race it.
func (t *streamTracker) wait() error {
	t.closeWg.Wait()
	return t.closeErr
}
