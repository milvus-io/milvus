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

// Package pklookupfixture coordinates a single selected index dispatch between
// MiniCluster subprocesses. Only rewritten PingCAP markers call the server hooks.
package pklookupfixture

import (
	"context"
	"os"
	"path/filepath"
	"time"
)

const PinPoint = "github.com/milvus-io/milvus/internal/querynodev2/qnview/pinPKLookupRead"

type Pin struct {
	Trace, Dir        string
	Segment, Manifest int64
	Deadline          time.Time
}

type Handle struct {
	Trace, View       string
	Segment, Manifest int64
	Timestamp         uint64
	PID               int
}

func (p Pin) Arm(path string) error { return write(path, p) }
func (p Pin) Captured() (Handle, bool) {
	var h Handle
	ok := read(filepath.Join(p.Dir, "handle.json"), &h)
	return h, ok
}
func (p Pin) Release() error { return (Target{Dir: p.Dir}).Release() }

// PinRead runs after the segment manager unlocks. The calling request still
// owns the handle. A retry, different trace or new manifest cannot satisfy it.
func PinRead(ctx context.Context, value any, h Handle) {
	path, ok := value.(string)
	var p Pin
	if !ok || !read(path, &p) || p.Trace != h.Trace || p.Segment != h.Segment || p.Manifest != h.Manifest || p.Trace == "" {
		return
	}
	target := Target{Dir: p.Dir}
	if !target.activeUntil(p.Deadline) || os.Mkdir(filepath.Join(p.Dir, "pin"), 0o700) != nil {
		return
	}
	h.PID = os.Getpid()
	if err := write(filepath.Join(p.Dir, "handle.json"), h); err != nil {
		panic(err)
	}
	target.wait(ctx, p.Deadline)
}

const LoadPoint = "github.com/milvus-io/milvus/internal/querynodev2/segments/rejectPKLookupLoad"

type LoadIdentity struct {
	Collection, Segment, Index, Build, Version int64
}
type LoadGate struct {
	LoadIdentity
	Dir      string
	Deadline time.Time
}
type RejectedLoad struct {
	LoadIdentity
	Manifest string
	PID      int
}

func (g LoadGate) Arm(path string) error { return write(path, g) }
func (g LoadGate) Release() error        { return (Target{Dir: g.Dir}).Release() }
func (g LoadGate) Captured() (RejectedLoad, bool) {
	var hit RejectedLoad
	ok := read(filepath.Join(g.Dir, "rejected.json"), &hit)
	return hit, ok
}

// RejectLoad fails every attempt for one exact physical build until release.
// Capture the first attempt only, including the manifest actually opened.
func RejectLoad(value any, id LoadIdentity, manifest string) bool {
	path, ok := value.(string)
	var g LoadGate
	if !ok || id.Index >= 0 || !read(path, &g) || g.LoadIdentity != id || !(Target{Dir: g.Dir}).activeUntil(g.Deadline) {
		return false
	}
	if os.Mkdir(filepath.Join(g.Dir, "first"), 0o700) == nil {
		if err := write(filepath.Join(g.Dir, "rejected.json"), RejectedLoad{id, manifest, os.Getpid()}); err != nil {
			panic(err)
		}
	}
	return true
}
