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

package analyze

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// IsClusterInitAnalyzeTask reports whether an AnalyzeTask is a Cluster Index V=1 initialization task
// (as opposed to a legacy non-cluster AnalyzeTask where CandidateSnapshot and Scope are nil).
func IsClusterInitAnalyzeTask(t *indexpb.AnalyzeTask) bool {
	return t != nil && (t.GetCandidateSnapshot() != nil || t.GetScope() != nil)
}

// ResolveClusterTaskScope returns the ClusterScope owned by a Cluster Index AnalyzeTask.
func ResolveClusterTaskScope(t *indexpb.AnalyzeTask) *clusteringpb.ClusterScope {
	if t == nil {
		return nil
	}
	if s := t.GetScope(); s != nil && s.GetCollectionId() > 0 {
		return s
	}
	if s := t.GetCandidateSnapshot().GetScope(); s != nil && s.GetCollectionId() > 0 {
		return s
	}
	if s := t.GetPublishedSnapshot().GetScope(); s != nil && s.GetCollectionId() > 0 {
		return s
	}
	return &clusteringpb.ClusterScope{
		CollectionId: t.GetCollectionID(),
		PartitionId:  t.GetPartitionID(),
		FieldId:      t.GetFieldID(),
	}
}

func clusterTaskOwner(t *indexpb.AnalyzeTask, id int64, scope *clusteringpb.ClusterScope) bool {
	if id <= 0 || !IsClusterInitAnalyzeTask(t) {
		return false
	}
	if ts := ResolveClusterTaskScope(t); ts != nil && scope != nil && ts.GetChannel() != "" && scope.GetChannel() != "" {
		return proto.Equal(ts, scope)
	}
	return scope != nil &&
		scope.GetCollectionId() == t.GetCollectionID() &&
		scope.GetPartitionId() == t.GetPartitionID() &&
		scope.GetFieldId() == t.GetFieldID()
}

// AbortClusterTask stops scheduling before terminalizing and dropping a Cluster Index Init AnalyzeTask.
func (m *AnalyzeMeta) AbortClusterTask(ctx context.Context, id int64, scope *clusteringpb.ClusterScope, abort func(int64)) error {
	child, err := m.registeredTask(ctx, id)
	if err != nil {
		return err
	}
	if child != nil && !clusterTaskOwner(child, id, scope) {
		return merr.WrapErrDataIntegrityMsg("Analyze task %d is owned by a different scope", id)
	}
	if abort != nil {
		abort(id)
	}
	m.Lock()
	defer m.Unlock()
	t := m.Tasks[id]
	if t == nil {
		return nil
	}
	if !clusterTaskOwner(t, id, scope) {
		return merr.WrapErrDataIntegrityMsg("Analyze task %d is owned by a different scope", id)
	}
	if t.State != indexpb.JobState_JobStateFinished && t.State != indexpb.JobState_JobStateFailed {
		cloneT := proto.Clone(t).(*indexpb.AnalyzeTask)
		cloneT.State = indexpb.JobState_JobStateFailed
		cloneT.FailReason = "cluster scope aborted"
		if err := m.saveTask(cloneT); err != nil {
			return err
		}
	}
	if err := m.Catalog.Update(ctx, metastore.DropAnalyzeTask(id)); err != nil {
		return err
	}
	m.DropTaskFromMemoryLocked(id)
	return nil
}

// DropTerminalClusterTask retires a terminal Cluster Index Init AnalyzeTask catalog entry.
func (m *AnalyzeMeta) DropTerminalClusterTask(ctx context.Context, id int64, scope *clusteringpb.ClusterScope) error {
	m.Lock()
	defer m.Unlock()
	t := m.Tasks[id]
	if t == nil {
		return nil
	}
	if !clusterTaskOwner(t, id, scope) {
		return merr.WrapErrDataIntegrityMsg("cluster Analyze GC owner mismatch for task %d", id)
	}
	if t.State != indexpb.JobState_JobStateFinished && t.State != indexpb.JobState_JobStateFailed {
		return merr.WrapErrServiceNotReadyMsg("cluster Analyze task %d has not stopped", id)
	}
	if err := m.Catalog.Update(ctx, metastore.DropAnalyzeTask(id)); err != nil {
		return err
	}
	m.DropTaskFromMemoryLocked(id)
	return nil
}
