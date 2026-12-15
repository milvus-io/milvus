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

package pkindex

import (
	"context"
	"sync"

	"github.com/cockroachdb/errors"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

// fakeStorageRoot is the object storage root path used by fakeCommitter.
const fakeStorageRoot = "root"

// fakeCommitter applies flushes the way the manifest service does, with the
// SST base path of a new manifest under fakeStorageRoot. A flush is fenced or
// rejected until assign gives the pchannel meta the term of the flush.
type fakeCommitter struct {
	mu sync.Mutex
	// assignedTerm is the term of the pchannel meta of the streaming
	// coordinator, 0 when the pchannel is not assigned. The manifest service
	// fences a flush of another term with it; the tests set it with assign.
	assignedTerm int64
	manifests    map[string]*fakeManifest
	// history keeps every manifest version, by vchannel.
	history map[string][]*fakeManifest

	commitErrs []error
	loseNext   bool
	// commitEntered gets a value when CommitFlush starts, if it is not nil.
	commitEntered chan struct{}
	// commitBlock blocks CommitFlush until it is closed, if it is not nil.
	commitBlock chan struct{}

	requests []FlushArgs
	// applied records whether each flush that the fake manifest service
	// accepted changed the manifest.
	applied []bool
	// rewrite changes the returned manifest, if it is not nil.
	rewrite func(m ManifestView) ManifestView
	// applyErrs are the errors of the manifest edits, such as a duplicate table.
	applyErrs []error
}

// newFakeCommitter creates a fakeCommitter where no vchannel has a manifest.
func newFakeCommitter() *fakeCommitter {
	return &fakeCommitter{
		manifests: make(map[string]*fakeManifest),
		history:   make(map[string][]*fakeManifest),
	}
}

// assign makes term the term of the pchannel meta, as the streaming
// coordinator does when it assigns the pchannel.
func (c *fakeCommitter) assign(term int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.assignedTerm = term
}

func (c *fakeCommitter) store(vchannel string, m *fakeManifest, changed bool) {
	c.manifests[vchannel] = m
	if changed {
		c.history[vchannel] = append(c.history[vchannel], m)
	}
}

// CommitFlush implements Committer.
func (c *fakeCommitter) CommitFlush(ctx context.Context, args FlushArgs) (ManifestView, error) {
	args.AddSSTs = append([]sst.Info(nil), args.AddSSTs...)
	c.mu.Lock()
	c.requests = append(c.requests, args)
	entered, block := c.commitEntered, c.commitBlock
	c.mu.Unlock()
	if entered != nil {
		entered <- struct{}{}
	}
	if block != nil {
		<-block
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.commitErrs) > 0 {
		err := c.commitErrs[0]
		c.commitErrs = c.commitErrs[1:]
		return ManifestView{}, err
	}
	basePath := pkroot.SSTBasePath(fakeStorageRoot, args.CollectionID, args.VChannel)
	next, changed, err := fakeFlush(c.manifests[args.VChannel], c.assignedTerm, args, basePath)
	if err != nil {
		c.applyErrs = append(c.applyErrs, err)
		return ManifestView{}, err
	}
	c.store(args.VChannel, next, changed)
	c.applied = append(c.applied, changed)
	if c.loseNext {
		c.loseNext = false
		return ManifestView{}, errors.Mark(errors.New("response lost"), pkroot.ErrUnavailable)
	}
	if c.rewrite != nil {
		return c.rewrite(next.View), nil
	}
	return next.View, nil
}

func (c *fakeCommitter) appliedList() []bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]bool(nil), c.applied...)
}

// manifest returns the current manifest of vchannel, a zero value when it
// does not exist.
func (c *fakeCommitter) manifest(vchannel string) ManifestView {
	c.mu.Lock()
	defer c.mu.Unlock()
	if m := c.manifests[vchannel]; m != nil {
		return m.View
	}
	return ManifestView{}
}

// version returns version v of the manifest of vchannel, nil when it does
// not exist.
func (c *fakeCommitter) version(vchannel string, v int64) *ManifestView {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, m := range c.history[vchannel] {
		if m.View.Version == v {
			view := m.View
			return &view
		}
	}
	return nil
}

func (c *fakeCommitter) requestList() []FlushArgs {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]FlushArgs(nil), c.requests...)
}

func (c *fakeCommitter) applyErrList() []error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]error(nil), c.applyErrs...)
}

func (c *fakeCommitter) set(f func(c *fakeCommitter)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	f(c)
}

// neverScheduler accepts every task and never runs it.
type neverScheduler struct{}

// Submit returns a handle whose task never runs.
func (neverScheduler) Submit(nodescheduler.Task, ...nodescheduler.Option) nodescheduler.TaskHandle {
	return neverHandle{}
}

type neverHandle struct{}

func (neverHandle) Cancel() {}

func (neverHandle) Wait(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}
