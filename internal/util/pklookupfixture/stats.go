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
	"os"
	"path/filepath"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const StatsPoint = "github.com/milvus-io/milvus/internal/datacoord/stats/holdPKLookupStats"

type StatsReceipt struct {
	Collection, Segment, Task, Version, Worker, Field, Build int64
	Kind                                                     string
}

type statsAttempt interface {
	GetFieldID() int64
	GetBuildID() int64
	GetVersion() int64
}

// Asynchronous stats jobs use TaskID as BuildID. Inline text stats do
// not have a worker receipt and may legitimately carry version zero.
func (r StatsReceipt) matches(stat statsAttempt) bool {
	return r.Task > 0 && r.Version > 0 && r.Task == r.Build && stat.GetFieldID() == r.Field &&
		stat.GetBuildID() == r.Build && stat.GetVersion() == r.Version
}

// CheckCatalog anchors the published record to the worker attempt, even
// when the catalog and manifest agree on the same stale result.
func (r StatsReceipt) CheckCatalog(seg *datapb.SegmentInfo, released bool) error {
	if seg.GetCollectionID() != r.Collection || seg.GetID() != r.Segment {
		return merr.WrapErrServiceInternalMsg("stats receipt %+v does not belong to segment %d", r, seg.GetID())
	}
	var stat statsAttempt
	var present bool
	switch r.Kind {
	case indexpb.StatsSubJob_TextIndexJob.String():
		stat, present = seg.GetTextStatsLogs()[r.Field]
	case indexpb.StatsSubJob_JsonKeyIndexJob.String():
		stat, present = seg.GetJsonKeyStats()[r.Field]
	default:
		return merr.WrapErrServiceInternalMsg("unknown stats job %q", r.Kind)
	}
	if present != released || (released && !r.matches(stat)) {
		return merr.WrapErrServiceInternalMsg("stats receipt %+v released=%t catalog present=%t build=%d version=%d", r, released, present, stat.GetBuildID(), stat.GetVersion())
	}
	return nil
}

// Mask only the selected completed stats sub-job. Do not block the scheduler
// or a sibling stats job on the same segment.
func HoldStats(value any, task *indexpb.StatsTask, result *workerpb.StatsResult) bool {
	path, ok := value.(string)
	var t Target
	if !ok || !read(path, &t) || t.CollectionID != task.GetCollectionID() || t.Fault != task.GetSubJobType().String() ||
		(t.SegmentID != 0 && t.SegmentID != task.GetSegmentID()) || result.GetTaskID() != task.GetTaskID() ||
		result.GetState() != indexpb.JobState_JobStateFinished || !t.activeUntil(t.BindDeadline) {
		return false
	}
	var stat statsAttempt
	switch task.GetSubJobType() {
	case indexpb.StatsSubJob_TextIndexJob:
		stat = result.GetTextStatsLogs()[t.FieldID]
	case indexpb.StatsSubJob_JsonKeyIndexJob:
		stat = result.GetJsonKeyStatsLogs()[t.FieldID]
	default:
		return false
	}
	got := StatsReceipt{
		Collection: t.CollectionID, Segment: task.GetSegmentID(), Task: task.GetTaskID(), Version: task.GetVersion(),
		Worker: task.GetNodeID(), Field: t.FieldID, Build: stat.GetBuildID(), Kind: t.Fault,
	}
	if !got.matches(stat) {
		return false
	}
	if os.Mkdir(filepath.Join(t.Dir, "stats"), 0o700) == nil {
		if err := write(filepath.Join(t.Dir, "stats", "hit.json"), got); err != nil {
			panic(err)
		}
		return true
	}
	first, ok := t.StatsHit()
	return ok && first == got
}

func (t Target) StatsHit() (StatsReceipt, bool) {
	var r StatsReceipt
	ok := read(filepath.Join(t.Dir, "stats", "hit.json"), &r)
	return r, ok
}

const DeferTextPoint = "github.com/milvus-io/milvus/internal/datanode/compactor/deferPKLookupText"

// Mix normally builds text indexes inline. Leave only the selected collection's
// text stats to the asynchronous inspector to exercise staging with missing stats.
func DeferText(value any, collection int64) bool {
	path, ok := value.(string)
	var t Target
	return ok && read(path, &t) && collection == t.CollectionID && t.Fault == indexpb.StatsSubJob_TextIndexJob.String() && t.activeUntil(t.BindDeadline)
}
