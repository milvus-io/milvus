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

// Package segmentload prepares, admits, and executes physical segment loads.
package segmentload

import (
	"context"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type LoadResource = loadresource.LoadResource

// New shares admission and disk sampling across the node's load plans.
func New(ctx context.Context, cm storage.ChunkManager) *Loader {
	duf := newDiskUsageFetcher(ctx)
	go duf.Start()
	return &Loader{cm: cm, duf: duf}
}

// Loader owns the QueryNode-wide admission ledger and disk usage sampler.
type Loader struct {
	cm    storage.ChunkManager
	pacer segmentLoadPacer
	duf   *diskUsageFetcher
}

// GetLocalDiskUsage returns the cached size of the local storage directory.
func (loader *Loader) GetLocalDiskUsage() (int64, error) {
	return loader.duf.GetDiskUsage()
}

// PrepareBase plans the first read of a new local segment. L0 has no data
// columns to load, so it prepares a read directly while still accounting for PK.
func (l *Loader) PrepareBase(ctx context.Context, segment *segments.LocalSegment, info *querypb.SegmentLoadInfo) (*Plan, error) {
	if l == nil || segment == nil {
		return nil, merr.WrapErrServiceInternalMsg("initial load requires a native loader and local segment")
	}
	collection := segment.GetCollection()
	var native *segments.NativeLoad
	var err error
	if info.GetLevel() == datapb.SegmentLevel_L0 {
		native, err = segment.PrepareReadLoad(ctx, nil, info, collection)
	} else {
		native, err = segment.PrepareInitialLoad(ctx, info)
	}
	if err != nil {
		return nil, err
	}
	return l.prepare(ctx, collection, info, native, segment)
}

// PrepareBaseFromRead plans the first read of a new local segment that shares
// immutable column/index handles from a compatible ReadState in another
// vchannel while initializing its own PK candidate and historical deltalogs.
func (l *Loader) PrepareBaseFromRead(ctx context.Context, segment *segments.LocalSegment, reuse segments.ReadState, info *querypb.SegmentLoadInfo) (*Plan, error) {
	if l == nil || segment == nil || reuse == nil {
		return nil, merr.WrapErrServiceInternalMsg("shared base load requires a native loader, local segment and source read state")
	}
	if err := segment.LoadReadState(reuse); err != nil {
		return nil, err
	}
	collection := segment.GetCollection()
	native, err := segment.PrepareReadLoad(ctx, nil, info, collection)
	if err != nil {
		return nil, err
	}
	return l.prepare(ctx, collection, info, native, segment)
}

// PrepareRead plans an incremental read of an existing base, reusing its PK and delete state.
// It borrows the source read only until PrepareRead returns.
func (l *Loader) PrepareRead(ctx context.Context, segment *segments.LocalSegment, reuse segments.ReadState, info *querypb.SegmentLoadInfo, collection *segments.Collection) (*Plan, error) {
	if l == nil {
		return nil, merr.WrapErrServiceInternalMsg("physical read preparation requires a native loader")
	}
	native, err := segment.PrepareReadLoad(ctx, reuse, info, collection)
	if err != nil {
		return nil, err
	}
	return l.prepare(ctx, collection, info, native, nil)
}

func (l *Loader) prepare(ctx context.Context, collection *segments.Collection, info *querypb.SegmentLoadInfo, native *segments.NativeLoad, base *segments.LocalSegment) (*Plan, error) {
	transferred := false
	defer func() {
		if !transferred {
			native.Close()
		}
	}()
	p := &Plan{loader: l, info: info, native: native, base: base}
	schema := collection.Schema()
	if base != nil {
		p.pk = newBasePKMode(schema)
	}
	var err error
	p.usage, err = estimatePhysicalLoad(ctx, schema, info, native.Estimate(), p.pk)
	if err != nil {
		return nil, err
	}
	transferred = true
	return p, nil
}
