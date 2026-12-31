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

//go:build test

package pkindex

import (
	"fmt"
	"sort"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
)

// fakeManifest aliases FakeManifest for in-package tests.
type fakeManifest = FakeManifest

// FakeManifest is a manifest of one vchannel as a fake manifest service
// keeps it. Tests use it to fake a Committer.
type FakeManifest struct {
	View ManifestView
	// LastFlushTerm is the term of the last flush that changed the manifest.
	LastFlushTerm int64
	// MaxReclaimedSSTID is the reclaimed SST ID of the manifest pointer: a
	// flush must not add a table at or below it.
	MaxReclaimedSSTID sst.ID
}

// clone returns a copy of m that shares no slice with m.
func (m *FakeManifest) clone() *FakeManifest {
	c := *m
	c.View.SSTs = append([]sst.Info(nil), m.View.SSTs...)
	c.View.DroppedPartitions = append([]DroppedPartition(nil), m.View.DroppedPartitions...)
	return &c
}

var fakeFlush = FakeFlush

// FakeFlush applies a flush to cur (nil when the vchannel has no manifest),
// with the rules of the manifest service. assigned is the term of the
// pchannel meta of the streaming coordinator, and basePath the SST base path
// of a new manifest. It returns the manifest after the flush and whether the
// flush changed it:
//
//   - a term below assigned: ErrFenced,
//   - a term above assigned: ErrRejected (not the assigned term),
//   - no manifest: a new one, so the flush gives version 1,
//   - a checkpoint that does not move forward: cur when the term is the term
//     of the last flush (an applied retry), else ErrRejected,
//   - a table that is in cur or listed twice: ErrRejected,
//   - a table at or below cur.MaxReclaimedSSTID: ErrSSTReclaimed,
//   - else the next version with the new tables in front.
func FakeFlush(cur *FakeManifest, assigned int64, args FlushArgs, basePath string) (*FakeManifest, bool, error) {
	if args.PChannelTerm < assigned {
		return nil, false, errors.Wrapf(ErrFenced, "vchannel %s: assigned term %d, flush term %d", args.VChannel, assigned, args.PChannelTerm)
	}
	if args.PChannelTerm > assigned {
		return nil, false, errors.Wrapf(ErrRejected, "vchannel %s: term %d is not the assigned term", args.VChannel, args.PChannelTerm)
	}
	if cur == nil {
		cur = &FakeManifest{View: ManifestView{
			SSTBasePath:  basePath,
			CodecVersion: codec.CurrentVersion,
		}}
	}
	if args.CheckpointTimeTick <= cur.View.CheckpointTimeTick {
		if args.PChannelTerm != cur.LastFlushTerm {
			return nil, false, errors.Wrapf(ErrRejected, "vchannel %s: checkpoint regressed from %d to %d", args.VChannel, cur.View.CheckpointTimeTick, args.CheckpointTimeTick)
		}
		return cur.clone(), false, nil
	}
	seen := make(map[sst.ID]struct{}, len(cur.View.SSTs)+len(args.AddSSTs))
	for _, t := range cur.View.SSTs {
		seen[t.ID] = struct{}{}
	}
	for _, t := range args.AddSSTs {
		if _, ok := seen[t.ID]; ok {
			return nil, false, errors.Wrapf(ErrRejected, "vchannel %s: duplicate table %d", args.VChannel, t.ID)
		}
		seen[t.ID] = struct{}{}
	}
	for _, t := range args.AddSSTs {
		if t.ID <= cur.MaxReclaimedSSTID {
			return nil, false, errors.Wrapf(ErrSSTReclaimed, "vchannel %s: table %d, reclaimed sst ID %d", args.VChannel, t.ID, cur.MaxReclaimedSSTID)
		}
	}
	next := cur.clone()
	next.View.Version++
	if next.View.CodecVersion == 0 {
		next.View.CodecVersion = codec.CurrentVersion
	}
	next.LastFlushTerm = args.PChannelTerm
	next.View.CheckpointTimeTick = args.CheckpointTimeTick
	if args.ResetTimeTick > 0 {
		next.View.SSTs = append([]sst.Info(nil), args.AddSSTs...)
	} else {
		next.View.SSTs = append(append([]sst.Info(nil), args.AddSSTs...), cur.View.SSTs...)
	}
	if len(next.View.SSTs) == 0 {
		next.View.DroppedPartitions = nil
	} else {
		merged := make(map[int64]uint64, len(cur.View.DroppedPartitions)+len(args.AddDroppedPartitions))
		for _, dp := range cur.View.DroppedPartitions {
			if dp.DropTimeTick > args.ResetTimeTick && dp.DropTimeTick > merged[dp.PartitionID] {
				merged[dp.PartitionID] = dp.DropTimeTick
			}
		}
		for _, dp := range args.AddDroppedPartitions {
			if dp.DropTimeTick > args.ResetTimeTick && dp.DropTimeTick > cur.View.CheckpointTimeTick && dp.DropTimeTick > merged[dp.PartitionID] {
				merged[dp.PartitionID] = dp.DropTimeTick
			}
		}
		if len(merged) == 0 {
			next.View.DroppedPartitions = nil
		} else {
			out := make([]DroppedPartition, 0, len(merged))
			for pid, tt := range merged {
				out = append(out, DroppedPartition{PartitionID: pid, DropTimeTick: tt})
			}
			sort.Slice(out, func(i, j int) bool { return out[i].PartitionID < out[j].PartitionID })
			next.View.DroppedPartitions = out
		}
	}
	return next, true, nil
}

// FakeRecoveryManifest returns the RecoveryManifest of a vchannel's
// FakeManifest (nil when the vchannel has none).
func FakeRecoveryManifest(vchannel string, cur *FakeManifest) RecoveryManifest {
	if cur == nil {
		return RecoveryManifest{}
	}
	return RecoveryManifest{
		Found:   true,
		Version: cur.View.Version,
		BodyKey: fmt.Sprintf("manifest/%s/v%d", vchannel, cur.View.Version),
	}
}
