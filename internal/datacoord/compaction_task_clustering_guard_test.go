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
// Copyright (c) KIOXIA Corporation. All rights reserved.
// Licensed under the MIT license.

package datacoord

// Kioxia clustering-compaction / tail-mode sanity guard.
//
// Purpose: run after every upstream merge to fail LOUD if a merge drops or
// silently reshapes a Kioxia clustering-compaction (tail mode) feature. This
// file lives in package datacoord on purpose: it is the one package that can
// reference the full tail-mode surface across subpackages
// (compaction/policy, compaction/task, meta, partitionstats) without an import
// cycle, so it can pin symbols that the subpackage-local guards cannot.
//
// Run: go test -tags dynamic,test ./internal/datacoord/ -run TestGuard_TailMode_CompileSurface
//
// A failure here is a MERGE REGRESSION: fix production to restore the feature,
// never weaken an assertion to make it pass.

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// TestGuard_TailMode_CompileSurface pins the compile-time surface of the
// clustering-compaction tail-mode feature: proto enum/fields, the datacoord
// custom clustering view, the tail decision helper, and the clustering task's
// exported entrypoint. If a merge removes or reshapes any of these, this test
// stops compiling (or its assertions fail), flagging the regression.
func TestGuard_TailMode_CompileSurface(t *testing.T) {
	// --- proto enum: the two clustering compaction modes must exist. ---
	// A merge that drops the `ClusteringCompactionMode` enum or the `tail` value
	// (i.e. regenerated data_coord.pb.go from upstream proto) breaks here.
	var full datapb.ClusteringCompactionMode = datapb.ClusteringCompactionMode_full //nolint:staticcheck // explicit type is the merge-regression guard
	var tail datapb.ClusteringCompactionMode = datapb.ClusteringCompactionMode_tail //nolint:staticcheck // explicit type is the merge-regression guard
	assert.NotEqual(t, full, tail, "ClusteringCompactionMode_full and _tail must be distinct enum values")

	// --- proto fields on CompactionTask that drive tail mode. ---
	taskProto := &datapb.CompactionTask{
		Type:                     datapb.CompactionType_ClusteringCompaction,
		ClusteringCompactionMode: datapb.ClusteringCompactionMode_tail,
	}
	assert.Equal(t, datapb.ClusteringCompactionMode_tail, taskProto.GetClusteringCompactionMode(),
		"CompactionTask.ClusteringCompactionMode (getter) must survive merges")

	// --- proto fields on CompactionPlan that carry tail info to the DataNode. ---
	plan := &datapb.CompactionPlan{
		ClusteringCompactionMode:  datapb.ClusteringCompactionMode_tail,
		PreviousCompactionVersion: 42,
	}
	assert.Equal(t, datapb.ClusteringCompactionMode_tail, plan.GetClusteringCompactionMode(),
		"CompactionPlan.ClusteringCompactionMode must survive merges")
	assert.Equal(t, int64(42), plan.GetPreviousCompactionVersion(),
		"CompactionPlan.PreviousCompactionVersion must survive merges")

	// --- proto field on CompactionPlanResult: ignored (unmodified) tail segments. ---
	result := &datapb.CompactionPlanResult{
		IgnoredInputSegments: []int64{101},
	}
	assert.Equal(t, []int64{101}, result.GetIgnoredInputSegments(),
		"CompactionPlanResult.IgnoredInputSegments must survive merges")

	// --- proto fields on SegmentInfo used by tail mode: IsTail, IsSink. ---
	seg := &datapb.SegmentInfo{IsTail: true, IsSink: true}
	assert.True(t, seg.GetIsTail(), "SegmentInfo.IsTail getter must survive merges")
	assert.True(t, seg.GetIsSink(), "SegmentInfo.IsSink getter must survive merges")

	// --- datacoord custom clustering view carries the compaction mode. ---
	// The Kioxia refactor moved this view into the compaction/policy package and
	// exported its fields; the mode must still be carried on the view.
	view := &policy.ClusteringSegmentsView{Mode: datapb.ClusteringCompactionMode_tail}
	assert.Equal(t, datapb.ClusteringCompactionMode_tail, view.Mode,
		"policy.ClusteringSegmentsView.Mode field must survive merges")

	// --- custom package-level tail decision helper must exist with this signature. ---
	// Referencing the function value forces the symbol + signature to resolve.
	// The Kioxia refactor exported this as policy.TriggerClusteringCompactionPolicy
	// and returns the resolved compaction mode so the trigger can route tail vs full.
	var _ func(context.Context, *partitionstats.PartitionStatsMeta, int64, int64, string, []*meta.SegmentInfo, *schemapb.FieldSchema) (bool, datapb.ClusteringCompactionMode, []*meta.SegmentInfo, error) = policy.TriggerClusteringCompactionPolicy //nolint:staticcheck // explicit type is the merge-regression guard

	// --- clustering compaction task exported entrypoint must exist. ---
	// Method expression forces the exported BuildCompactionRequest to exist on
	// the concrete task type. The tail-behavior methods it drives
	// (mergePartitionStats/completeTask/doAnalyze/doClean) are unexported and are
	// guarded inside the compaction/task package's own guard test.
	var _ func(*task.ClusteringCompactionTask) (*datapb.CompactionPlan, error) = (*task.ClusteringCompactionTask).BuildCompactionRequest //nolint:staticcheck // explicit type is the merge-regression guard
}
