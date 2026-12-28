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

package proxy

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Job status requests name a job by ID only, so they carry no privilege
// annotation and PrivilegeInterceptor lets them through. Each handler below
// resolves the collection that owns the job and authorizes the caller on it.
// A job that does not exist and a job the caller may not see give the same
// answer. A caller holding the privilege on every collection sees the job
// even after its collection was dropped (see resourceSubject).

// hideMissingJob answers a lookup of a job DataCoord does not have, reported
// as absent, the same way as a job outside the caller's grants. A caller who
// may see every job learns nothing from the difference and keeps DataCoord's
// error.
func hideMissingJob(ctx context.Context, err error, absent error, action string, denied func() error) error {
	if !errors.Is(err, absent) {
		return err
	}
	subject, subjectErr := resourceSubject(ctx, action)
	if subjectErr != nil {
		return subjectErr
	}
	if subject.bypass {
		return err
	}
	return denied()
}

func restoreJobDenied() error {
	// Do not reveal whether a job exists or the database/collection that owns it.
	return merr.WrapErrPrivilegeNotPermitted("not allowed to access restore snapshot job")
}

// authorizeRestoreSnapshotJob lets the caller see a restore job when they may
// do any of what starts or completes one: RestoreSnapshot on the target
// collection, RestoreSnapshot on the source collection (what RestoreSnapshot
// itself is authorized on; the target is created by the job), RestoreSnapshot
// at database "*" (what a restore into another database is authorized on), or,
// for a job restored from an external snapshot, the global
// RestoreExternalSnapshot.
// targetVisible reports whether the caller may also see which collection the
// job restores into: only a caller authorized on the target or at database "*" may. target is
// that collection as resolved for the check, nil for a caller that is not
// checked per object.
func (node *Proxy) authorizeRestoreSnapshotJob(ctx context.Context, info *datapb.RestoreSnapshotInfo) (targetVisible bool, target *collectionResource, err error) {
	restore := commonpb.ObjectPrivilege_PrivilegeRestoreSnapshot.String()
	subject, err := resourceSubject(ctx, restore)
	if err != nil {
		return false, nil, err
	}
	if subject.bypass {
		return true, nil, nil
	}
	if info == nil {
		return false, nil, restoreJobDenied()
	}
	// A restore into another database is authorized at database "*", where the
	// legacy cluster-wide All and Admin grants count too. They match no
	// collection of a named database, so the checks below would miss them.
	if allowed, err := subject.permitsCluster(commonpb.ObjectType_Collection, restore); err != nil || allowed {
		return allowed, nil, err
	}
	if targetID := info.GetCollectionId(); targetID > 0 {
		resource, allowed, err := node.authorizeCollectionID(ctx, targetID, subject, restore, "restore snapshot job")
		if err != nil || allowed {
			return allowed, resource, err
		}
	}
	if info.GetExternal() {
		allowed, err := subject.permitsCluster(commonpb.ObjectType_Global, commonpb.ObjectPrivilege_PrivilegeRestoreExternalSnapshot.String())
		if err != nil || allowed {
			return false, nil, err
		}
	}
	// Coordinators that predate source_collection_id report zero; the job can
	// then be authorized only through its target.
	if source := info.GetSourceCollectionId(); source > 0 {
		_, allowed, err := node.authorizeCollectionID(ctx, source, subject, restore, "restore snapshot job")
		if err != nil || allowed {
			return false, nil, err
		}
	}
	return false, nil, restoreJobDenied()
}

func refreshJobDenied() error {
	// Do not reveal whether a job exists or the database/collection that owns it.
	return merr.WrapErrPrivilegeNotPermitted("not allowed to access refresh external collection job")
}

// refreshJobAuthorizer decides refresh jobs against the privilege that starts
// them, RefreshExternalCollection on the owning collection. Decisions are kept
// for one request only, so a revocation or DDL is seen by the next request.
type refreshJobAuthorizer struct {
	node      *Proxy
	subject   rbacSubject
	decisions map[int64]bool
}

func (node *Proxy) newRefreshJobAuthorizer(ctx context.Context) (*refreshJobAuthorizer, error) {
	subject, err := resourceSubject(ctx, commonpb.ObjectPrivilege_PrivilegeRefreshExternalCollection.String())
	if err != nil {
		return nil, err
	}
	return &refreshJobAuthorizer{node: node, subject: subject, decisions: make(map[int64]bool)}, nil
}

func (a *refreshJobAuthorizer) permits(ctx context.Context, job *datapb.ExternalCollectionRefreshJob) (bool, error) {
	if a.subject.bypass {
		return true, nil
	}
	collectionID := job.GetCollectionId()
	if allowed, ok := a.decisions[collectionID]; ok {
		return allowed, nil
	}
	_, allowed, err := a.node.authorizeCollectionID(ctx, collectionID, a.subject,
		commonpb.ObjectPrivilege_PrivilegeRefreshExternalCollection.String(), "refresh external collection job")
	if err != nil {
		return false, err
	}
	a.decisions[collectionID] = allowed
	return allowed, nil
}

func compactionDenied() error {
	// Do not reveal whether a compaction exists or the database/collection that owns it.
	// It reaches the owner of a compaction too, once its collection was dropped
	// or its tasks were cleaned up.
	return merr.WrapErrPrivilegeNotPermitted("compaction does not exist or is not accessible")
}

// compactionSubject is the caller to authorize for compaction status. A
// caller that is not checked per object needs no task lookup.
func compactionSubject(ctx context.Context) (rbacSubject, error) {
	return resourceSubject(ctx, commonpb.ObjectPrivilege_PrivilegeCompaction.String())
}

// authorizeCompactionID lets subject see what a compaction ID selected. An ID
// DataCoord has nothing for is denied like a compaction outside the caller's
// grants. The denial is an error, not the UndefiedState DataCoord reports for
// an unknown ID: clients wait for a compaction by polling until it completes,
// so a caller that lost access to it, for one because its collection was
// dropped, would never stop waiting. An ID that has a state but no tasks is
// returned as is: -1 (a manual compaction that planned nothing), or a manual
// rewrite target before its tasks are generated or after they are cleaned up.
func (node *Proxy) authorizeCompactionID(ctx context.Context, subject rbacSubject, plans *milvuspb.GetCompactionPlansResponse) error {
	if !subject.bypass && len(plans.GetMergeInfos()) == 0 && plans.GetState() == commonpb.CompactionState_UndefiedState {
		return compactionDenied()
	}
	return node.authorizeCompactionPlans(ctx, subject, plans)
}

// authorizeCompactionPlans requires Compaction, the privilege that starts a
// manual compaction, on every collection the tasks belong to.
func (node *Proxy) authorizeCompactionPlans(ctx context.Context, subject rbacSubject, plans *milvuspb.GetCompactionPlansResponse) error {
	if subject.bypass {
		return nil
	}
	checked := make(map[int64]struct{})
	for _, info := range plans.GetMergeInfos() {
		collectionID := info.GetCollectionId()
		if _, ok := checked[collectionID]; ok {
			continue
		}
		checked[collectionID] = struct{}{}
		_, allowed, err := node.authorizeCollectionID(ctx, collectionID, subject,
			commonpb.ObjectPrivilege_PrivilegeCompaction.String(), "compaction")
		if err != nil {
			return err
		}
		if !allowed {
			return compactionDenied()
		}
	}
	return nil
}
