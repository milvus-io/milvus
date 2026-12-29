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
	"slices"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/privilege"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type statusAuthzCollection struct {
	db, name string
}

// statusAuthzCoordinator serves job, compaction and segment metadata
// for collections in several databases. The authenticated "reader" holds the
// role metadata_reader, whose grants each test sets; "no_roles" holds none;
// "operator" holds the built-in admin role.
type statusAuthzCoordinator struct {
	*metadataPrivilegeCoordinator
	collections map[int64]statusAuthzCollection

	restoreJobs map[int64]*datapb.RestoreSnapshotInfo
	refreshJobs []*datapb.ExternalCollectionRefreshJob
	compactions map[int64]*milvuspb.GetCompactionPlansResponse
	segments    map[int64]*datapb.SegmentInfo
}

func newStatusAuthzCoordinator(t *testing.T) *statusAuthzCoordinator {
	base, _ := setupMetadataPrivileges(t)
	c := &statusAuthzCoordinator{
		metadataPrivilegeCoordinator: base,
		collections: map[int64]statusAuthzCollection{
			41: {db: "tenant_b", name: "records"},
			50: {db: "tenant_b", name: "restored"},
			60: {db: "tenant_c", name: "other"},
		},
	}
	c.grant(t)
	return c
}

type statusAuthzGrant struct {
	db, collection string
	privilege      commonpb.ObjectPrivilege
}

// grant replaces the grants of metadata_reader. An empty db and collection
// grant the privilege globally; "*" and "*" grant it on every collection of
// every database.
func (c *statusAuthzCoordinator) grant(t *testing.T, grants ...statusAuthzGrant) {
	c.policies = nil
	for _, g := range grants {
		if g.db == "" && g.collection == "" {
			c.policies = append(c.policies, funcutil.PolicyForPrivilege("metadata_reader",
				commonpb.ObjectType_Global.String(), util.AnyWord, g.privilege.String(), util.AnyWord))
			continue
		}
		c.policies = append(c.policies, funcutil.PolicyForPrivilege("metadata_reader",
			commonpb.ObjectType_Collection.String(), g.collection, g.privilege.String(), g.db))
	}
	require.NoError(t, privilege.InitPrivilegeCache(context.Background(), c))
}

// builtinGroup grants, on one collection, every privilege of a built-in
// privilege group. RootCoord expands such groups before Proxy sees them.
func builtinGroup(db, collection string, group []string) []statusAuthzGrant {
	grants := make([]statusAuthzGrant, 0, len(group))
	for _, name := range group {
		value, ok := commonpb.ObjectPrivilege_value[util.PrivilegeNameForMetastore(name)]
		if !ok {
			continue // Not an object privilege (the deprecated Expr); nothing checks it.
		}
		grants = append(grants, statusAuthzGrant{db, collection, commonpb.ObjectPrivilege(value)})
	}
	return grants
}

func (c *statusAuthzCoordinator) ListPolicy(context.Context, *internalpb.ListPolicyRequest, ...grpc.CallOption) (*internalpb.ListPolicyResponse, error) {
	return &internalpb.ListPolicyResponse{
		Status: merr.Success(), PolicyInfos: c.policies,
		UserRoles: []string{
			funcutil.EncodeUserRoleCache("reader", "metadata_reader"),
			funcutil.EncodeUserRoleCache("operator", util.RoleAdmin),
		},
	}, nil
}

func (c *statusAuthzCoordinator) DescribeCollection(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
	c.describeCalls++
	respond := func(id int64, coll statusAuthzCollection) *milvuspb.DescribeCollectionResponse {
		return &milvuspb.DescribeCollectionResponse{
			Status: merr.Success(), CollectionID: id, DbName: coll.db,
			Schema: &schemapb.CollectionSchema{Name: coll.name, Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "pk"},
			}},
			UpdateTimestamp: 100, UpdateTimestampStr: "100",
		}
	}
	if id := req.GetCollectionID(); id != 0 {
		coll, ok := c.collections[id]
		if !ok {
			return &milvuspb.DescribeCollectionResponse{Status: merr.Status(merr.WrapErrCollectionNotFound(id))}, nil
		}
		return respond(id, coll), nil
	}
	db := req.GetDbName()
	if db == "" {
		db = util.DefaultDBName
	}
	for id, coll := range c.collections {
		if coll.db == db && coll.name == req.GetCollectionName() {
			return respond(id, coll), nil
		}
	}
	return &milvuspb.DescribeCollectionResponse{Status: merr.Status(merr.WrapErrCollectionNotFoundWithDB(db, req.GetCollectionName()))}, nil
}

// GetRestoreSnapshotState answers as DataCoord does, including its error for
// an absent job.
func (c *statusAuthzCoordinator) GetRestoreSnapshotState(_ context.Context, req *datapb.GetRestoreSnapshotStateRequest, _ ...grpc.CallOption) (*datapb.GetRestoreSnapshotStateResponse, error) {
	info, ok := c.restoreJobs[req.GetJobId()]
	if !ok {
		return &datapb.GetRestoreSnapshotStateResponse{
			Status: merr.Status(merr.WrapErrImportSysFailedMsg("restore job not found: jobID=%d", req.GetJobId())),
		}, nil
	}
	return &datapb.GetRestoreSnapshotStateResponse{Status: merr.Success(), Info: proto.Clone(info).(*datapb.RestoreSnapshotInfo)}, nil
}

func (c *statusAuthzCoordinator) GetRefreshExternalCollectionProgress(_ context.Context, req *datapb.GetRefreshExternalCollectionProgressRequest, _ ...grpc.CallOption) (*datapb.GetRefreshExternalCollectionProgressResponse, error) {
	for _, job := range c.refreshJobs {
		if job.GetJobId() == req.GetJobId() {
			return &datapb.GetRefreshExternalCollectionProgressResponse{Status: merr.Success(), JobInfo: proto.Clone(job).(*datapb.ExternalCollectionRefreshJob)}, nil
		}
	}
	return &datapb.GetRefreshExternalCollectionProgressResponse{
		Status: merr.Status(merr.WrapErrParameterInvalidMsg("refresh job %d not found", req.GetJobId())),
	}, nil
}

func (c *statusAuthzCoordinator) ListRefreshExternalCollectionJobs(_ context.Context, req *datapb.ListRefreshExternalCollectionJobsRequest, _ ...grpc.CallOption) (*datapb.ListRefreshExternalCollectionJobsResponse, error) {
	resp := &datapb.ListRefreshExternalCollectionJobsResponse{Status: merr.Success()}
	for _, job := range c.refreshJobs {
		if req.GetCollectionId() == 0 || job.GetCollectionId() == req.GetCollectionId() {
			resp.Jobs = append(resp.Jobs, proto.Clone(job).(*datapb.ExternalCollectionRefreshJob))
		}
	}
	return resp, nil
}

// compactionPlans answers as DataCoord does: an ID it has nothing for is an
// undefined state, not an error.
func (c *statusAuthzCoordinator) compactionPlans(compactionID int64) *milvuspb.GetCompactionPlansResponse {
	if plans, ok := c.compactions[compactionID]; ok {
		return proto.Clone(plans).(*milvuspb.GetCompactionPlansResponse)
	}
	return &milvuspb.GetCompactionPlansResponse{Status: merr.Success(), State: commonpb.CompactionState_UndefiedState}
}

func (c *statusAuthzCoordinator) GetCompactionStateWithPlans(_ context.Context, req *milvuspb.GetCompactionPlansRequest, _ ...grpc.CallOption) (*milvuspb.GetCompactionPlansResponse, error) {
	if req.GetCollectionId() == 0 {
		return c.compactionPlans(req.GetCompactionID()), nil
	}
	resp := &milvuspb.GetCompactionPlansResponse{Status: merr.Success(), State: commonpb.CompactionState_UndefiedState}
	for _, plans := range c.compactions {
		for _, info := range plans.GetMergeInfos() {
			if info.GetCollectionId() == req.GetCollectionId() {
				resp.MergeInfos = append(resp.MergeInfos, info)
				resp.State = plans.GetState()
			}
		}
	}
	return resp, nil
}

// GetSegmentInfo stops at the first missing segment, as DataCoord does.
func (c *statusAuthzCoordinator) GetSegmentInfo(_ context.Context, req *datapb.GetSegmentInfoRequest, _ ...grpc.CallOption) (*datapb.GetSegmentInfoResponse, error) {
	resp := &datapb.GetSegmentInfoResponse{Status: merr.Success()}
	for _, id := range req.GetSegmentIDs() {
		info, ok := c.segments[id]
		if !ok {
			return &datapb.GetSegmentInfoResponse{Status: merr.Status(merr.WrapErrSegmentNotFound(id))}, nil
		}
		resp.Infos = append(resp.Infos, proto.Clone(info).(*datapb.SegmentInfo))
	}
	return resp, nil
}

func newStatusAuthzProxy(t *testing.T, coord *statusAuthzCoordinator) *Proxy {
	cache, err := metacache.NewMetaCache(coord)
	require.NoError(t, err)
	t.Cleanup(cache.Close)
	node := &Proxy{
		mixCoord:  coord,
		metaCache: cache,
		sched:     &scheduler.TaskScheduler{DdQueue: &scheduler.DdTaskQueue{}},
	}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	return node
}

func disableAuthorizationForTest(t *testing.T) {
	require.NoError(t, Params.Save(Params.CommonCfg.AuthorizationEnabled.Key, "false"))
	t.Cleanup(func() { Params.Save(Params.CommonCfg.AuthorizationEnabled.Key, "true") })
}

func userContext(user string) context.Context {
	return NewContextWithMetadata(context.Background(), user, "tenant_a")
}

// runDdTasksInline makes the DDL queue execute each task on the caller's
// goroutine, so that Proxy methods backed by tasks can run without a scheduler.
func runDdTasksInline(t *testing.T) {
	var execErr error
	enqueue := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(task taskmodel.Task) error {
		execErr = task.Execute(task.TraceCtx())
		return nil
	}).Build()
	wait := mockey.Mock((*TaskCondition).WaitToFinish).To(func() error { return execErr }).Build()
	t.Cleanup(func() {
		enqueue.UnPatch()
		wait.UnPatch()
	})
}

func TestRestoreSnapshotStateAuthorization(t *testing.T) {
	runDdTasksInline(t)
	coord := newStatusAuthzCoordinator(t)
	coord.restoreJobs = map[int64]*datapb.RestoreSnapshotInfo{
		// Restored from tenant_b.records into tenant_b.restored.
		7: {JobId: 7, SnapshotName: "nightly", CollectionId: 50, SourceCollectionId: 41, State: datapb.RestoreSnapshotState_RestoreSnapshotExecuting, Reason: "copying"},
		// Restored from an external snapshot into tenant_b.restored.
		8: {JobId: 8, SnapshotName: "imported", CollectionId: 50, External: true, State: datapb.RestoreSnapshotState_RestoreSnapshotCompleted},
		// Reported by a coordinator that predates the source identity.
		9: {JobId: 9, SnapshotName: "nightly", CollectionId: 50, State: datapb.RestoreSnapshotState_RestoreSnapshotCompleted},
		// Restored from tenant_b.records into a collection dropped since.
		10: {JobId: 10, SnapshotName: "nightly", CollectionId: 70, SourceCollectionId: 41, State: datapb.RestoreSnapshotState_RestoreSnapshotFailed},
	}
	node := newStatusAuthzProxy(t, coord)
	get := func(user string, jobID int64) *milvuspb.GetRestoreSnapshotStateResponse {
		resp, err := node.GetRestoreSnapshotState(userContext(user), &milvuspb.GetRestoreSnapshotStateRequest{JobId: jobID})
		require.NoError(t, err)
		return resp
	}
	restore := commonpb.ObjectPrivilege_PrivilegeRestoreSnapshot

	t.Run("denied_like_missing", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			user   string
			grants []statusAuthzGrant
		}{
			{"no_grants", "no_roles", nil},
			{"same_name_other_database", "reader", []statusAuthzGrant{{"tenant_a", "records", restore}, {"tenant_a", "restored", restore}}},
			{"other_privilege", "reader", []statusAuthzGrant{{"tenant_b", "records", commonpb.ObjectPrivilege_PrivilegeQuery}}},
			{"source_grant_on_external_job", "reader", []statusAuthzGrant{{"tenant_b", "records", restore}}},
			{"database_wide", "reader", []statusAuthzGrant{{"tenant_a", "*", restore}}},
			{"all_collections_other_privilege", "reader", []statusAuthzGrant{{"*", "*", commonpb.ObjectPrivilege_PrivilegeQuery}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				coord.grant(t, tc.grants...)
				missing := get(tc.user, 404)
				jobs := []int64{7, 8, 9, 10}
				if tc.name == "source_grant_on_external_job" {
					jobs = []int64{8, 9}
				}
				for _, jobID := range jobs {
					denied := get(tc.user, jobID)
					assert.ErrorIs(t, merr.Error(denied.GetStatus()), merr.ErrPrivilegeNotPermitted)
					assert.Nil(t, denied.GetInfo())
					assert.True(t, proto.Equal(denied, missing), "job %d: existing and missing jobs must look the same: %v / %v", jobID, denied, missing)
				}
			})
		}
	})

	t.Run("initiator_and_target_owner", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			grants  []statusAuthzGrant
			allowed []int64
			// whether the caller may see the target collection's database and name
			targetVisible bool
		}{
			// RestoreSnapshot itself is authorized on the source collection.
			{"source", []statusAuthzGrant{{"tenant_b", "records", restore}}, []int64{7, 10}, false},
			{"target", []statusAuthzGrant{{"tenant_b", "restored", restore}}, []int64{7, 8, 9}, true},
			{"collection_admin_group", builtinGroup("tenant_b", "records", util.CollectionAdminPrivileges), []int64{7, 10}, false},
			{"external_restore", []statusAuthzGrant{{"", "", commonpb.ObjectPrivilege_PrivilegeRestoreExternalSnapshot}}, []int64{8}, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				coord.grant(t, tc.grants...)
				for _, jobID := range []int64{7, 8, 9, 10} {
					resp := get("reader", jobID)
					allowed := false
					for _, id := range tc.allowed {
						allowed = allowed || id == jobID
					}
					if !allowed {
						assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrPrivilegeNotPermitted, "job %d", jobID)
						continue
					}
					require.NoError(t, merr.Error(resp.GetStatus()), "job %d", jobID)
					info := resp.GetInfo()
					assert.Equal(t, jobID, info.GetJobId())
					assert.Equal(t, coord.restoreJobs[jobID].GetState().String(), info.GetState().String(), "job %d", jobID)
					if tc.targetVisible {
						assert.Equal(t, "tenant_b", info.GetDbName(), "job %d", jobID)
						assert.Equal(t, "restored", info.GetCollectionName(), "job %d", jobID)
					} else {
						assert.Empty(t, info.GetDbName(), "job %d", jobID)
						assert.Empty(t, info.GetCollectionName(), "job %d", jobID)
					}
				}
			})
		}
	})

	t.Run("cluster_scoped_legacy_grants", func(t *testing.T) {
		// A legacy All or Admin grant at database "*" starts a restore into
		// another database, so it must also reach the job.
		for _, legacy := range []commonpb.ObjectPrivilege{commonpb.ObjectPrivilege_PrivilegeAll, commonpb.ObjectPrivilege_PrivilegeGroupAdmin} {
			coord.grant(t, statusAuthzGrant{"", "", legacy})
			_, err := PrivilegeInterceptor(userContext("reader"), &milvuspb.RestoreSnapshotRequest{
				DbName: "tenant_b", CollectionName: "records", TargetDbName: "tenant_d", TargetCollectionName: "copy", Name: "nightly",
			})
			require.NoError(t, err, legacy.String())
			for _, jobID := range []int64{7, 8, 9, 10} {
				resp := get("reader", jobID)
				require.NoError(t, merr.Error(resp.GetStatus()), "%s: job %d", legacy, jobID)
				assert.Equal(t, jobID, resp.GetInfo().GetJobId())
			}
			assert.Equal(t, "restored", get("reader", 7).GetInfo().GetCollectionName(), legacy.String())
		}
		// Grants that do not start such a restore do not reach the job either:
		// All on another database, and every cluster-level privilege.
		for _, g := range []struct{ db, privilege string }{
			{"tenant_a", commonpb.ObjectPrivilege_PrivilegeAll.String()},
			{util.AnyWord, util.AnyWord},
		} {
			coord.policies = []string{funcutil.PolicyForPrivilege("metadata_reader", commonpb.ObjectType_Global.String(), util.AnyWord, g.privilege, g.db)}
			require.NoError(t, privilege.InitPrivilegeCache(context.Background(), coord))
			_, err := PrivilegeInterceptor(userContext("reader"), &milvuspb.RestoreSnapshotRequest{
				DbName: "tenant_b", CollectionName: "records", TargetDbName: "tenant_d", TargetCollectionName: "copy", Name: "nightly",
			})
			require.Error(t, err, "%v", g)
			for _, jobID := range []int64{7, 9, 10} {
				assert.ErrorIs(t, merr.Error(get("reader", jobID).GetStatus()), merr.ErrPrivilegeNotPermitted, "%v: job %d", g, jobID)
			}
		}
	})

	t.Run("target_renamed", func(t *testing.T) {
		// The metadata cache still names the target as it was before a
		// rename; the caller is authorized on the new name only.
		coord.grant(t, statusAuthzGrant{"tenant_b", "restored", restore})
		require.Equal(t, "restored", get("reader", 7).GetInfo().GetCollectionName())
		coord.collections[50] = statusAuthzCollection{db: "tenant_d", name: "moved"}
		defer func() { coord.collections[50] = statusAuthzCollection{db: "tenant_b", name: "restored"} }()
		coord.grant(t, statusAuthzGrant{"tenant_d", "moved", restore})
		resp := get("reader", 7)
		require.NoError(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, "tenant_d", resp.GetInfo().GetDbName())
		assert.Equal(t, "moved", resp.GetInfo().GetCollectionName())
	})

	t.Run("unrestricted_callers", func(t *testing.T) {
		// The built-in admin role and a RestoreSnapshot grant on every
		// collection see every job, including one whose target was dropped.
		check := func(user string) {
			for _, jobID := range []int64{7, 8, 9, 10} {
				resp := get(user, jobID)
				require.NoError(t, merr.Error(resp.GetStatus()), "%s: job %d", user, jobID)
				assert.Equal(t, jobID, resp.GetInfo().GetJobId())
			}
			assert.Equal(t, "restored", get(user, 8).GetInfo().GetCollectionName(), user)
			// Such a caller learns nothing from absence and keeps DataCoord's error.
			assert.ErrorIs(t, merr.Error(get(user, 404).GetStatus()), merr.ErrImportSysFailed, user)
		}
		coord.grant(t)
		check(util.UserRoot)
		check("operator")
		coord.grant(t, statusAuthzGrant{"*", "*", restore})
		check("reader")
		disableAuthorizationForTest(t)
		resp := get("no_roles", 7)
		require.NoError(t, merr.Error(resp.GetStatus()))
		missing := get("no_roles", 404)
		assert.ErrorIs(t, merr.Error(missing.GetStatus()), merr.ErrImportSysFailed, "without authorization an absent job keeps its error")
	})
}

func TestRefreshExternalCollectionJobAuthorization(t *testing.T) {
	coord := newStatusAuthzCoordinator(t)
	coord.refreshJobs = []*datapb.ExternalCollectionRefreshJob{
		{JobId: 11, CollectionId: 41, CollectionName: "records", ExternalSource: "s3://tenant-b/records/", State: indexpb.JobState_JobStateFinished},
		{JobId: 12, CollectionId: 60, CollectionName: "other", ExternalSource: "s3://tenant-c/other/", State: indexpb.JobState_JobStateInProgress},
		// The collection was dropped after the job ran.
		{JobId: 13, CollectionId: 70, CollectionName: "dropped", ExternalSource: "s3://tenant-d/dropped/", State: indexpb.JobState_JobStateFailed},
	}
	node := newStatusAuthzProxy(t, coord)
	refresh := commonpb.ObjectPrivilege_PrivilegeRefreshExternalCollection
	progress := func(user string, jobID int64) *milvuspb.GetRefreshExternalCollectionProgressResponse {
		resp, err := node.GetRefreshExternalCollectionProgress(userContext(user), &milvuspb.GetRefreshExternalCollectionProgressRequest{JobId: jobID})
		require.NoError(t, err)
		return resp
	}
	list := func(user, db, name string) *milvuspb.ListRefreshExternalCollectionJobsResponse {
		resp, err := node.ListRefreshExternalCollectionJobs(userContext(user), &milvuspb.ListRefreshExternalCollectionJobsRequest{DbName: db, CollectionName: name})
		require.NoError(t, err)
		return resp
	}
	jobIDs := func(resp *milvuspb.ListRefreshExternalCollectionJobsResponse) []int64 {
		var ids []int64
		for _, job := range resp.GetJobs() {
			ids = append(ids, job.GetJobId())
		}
		return ids
	}

	t.Run("zero_grants", func(t *testing.T) {
		coord.grant(t)
		missing := progress("no_roles", 404)
		assert.ErrorIs(t, merr.Error(missing.GetStatus()), merr.ErrPrivilegeNotPermitted)
		for _, jobID := range []int64{11, 12, 13} {
			denied := progress("no_roles", jobID)
			assert.Nil(t, denied.GetJobInfo())
			assert.True(t, proto.Equal(denied, missing), "job %d: existing and missing jobs must look the same", jobID)
		}
		all := list("no_roles", "tenant_a", "")
		require.NoError(t, merr.Error(all.GetStatus()))
		assert.Empty(t, all.GetJobs())
		existing := list("no_roles", "tenant_b", "records")
		absent := list("no_roles", "tenant_b", "absent")
		assert.ErrorIs(t, merr.Error(existing.GetStatus()), merr.ErrPrivilegeNotPermitted)
		assert.Empty(t, existing.GetJobs())
		assert.True(t, proto.Equal(existing, absent), "existing and missing collections must look the same: %v / %v", existing, absent)
	})

	t.Run("owner", func(t *testing.T) {
		coord.grant(t, statusAuthzGrant{"tenant_b", "records", refresh})
		resp := progress("reader", 11)
		require.NoError(t, merr.Error(resp.GetStatus()))
		assert.Equal(t, "s3://tenant-b/records/", resp.GetJobInfo().GetExternalSource())
		missing := progress("reader", 404)
		for _, jobID := range []int64{12, 13} {
			assert.True(t, proto.Equal(progress("reader", jobID), missing), "job %d", jobID)
		}
		assert.Equal(t, []int64{11}, jobIDs(list("reader", "tenant_a", "")))
		named := list("reader", "tenant_b", "records")
		require.NoError(t, merr.Error(named.GetStatus()))
		assert.Equal(t, []int64{11}, jobIDs(named))
		// The same name in another database does not authorize this one.
		coord.grant(t, statusAuthzGrant{"tenant_a", "records", refresh})
		others := list("reader", "tenant_a", "")
		require.NoError(t, merr.Error(others.GetStatus()))
		assert.Empty(t, others.GetJobs())
		assert.ErrorIs(t, merr.Error(progress("reader", 11).GetStatus()), merr.ErrPrivilegeNotPermitted)
		assert.ErrorIs(t, merr.Error(list("reader", "tenant_b", "records").GetStatus()), merr.ErrPrivilegeNotPermitted)
	})

	t.Run("dropped_collection", func(t *testing.T) {
		// Only a RefreshExternalCollection grant on every collection reaches
		// a job whose collection was dropped; a database-wide one does not.
		missing := progress("reader", 404)
		for _, tc := range []struct {
			name    string
			grants  []statusAuthzGrant
			visible []int64
		}{
			{"all_collections", []statusAuthzGrant{{"*", "*", refresh}}, []int64{11, 12, 13}},
			// A legacy All grant is not the instance-wide grant, as for
			// import jobs.
			{"cluster_legacy_all", []statusAuthzGrant{{"", "", commonpb.ObjectPrivilege_PrivilegeAll}}, nil},
			{"database_wide", []statusAuthzGrant{{"tenant_b", "*", refresh}}, []int64{11}},
			{"all_collections_other_privilege", []statusAuthzGrant{{"*", "*", commonpb.ObjectPrivilege_PrivilegeQuery}}, nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				coord.grant(t, tc.grants...)
				listed := list("reader", "tenant_a", "")
				require.NoError(t, merr.Error(listed.GetStatus()))
				assert.Equal(t, tc.visible, jobIDs(listed))
				for _, jobID := range []int64{11, 12, 13} {
					got := progress("reader", jobID)
					if slices.Contains(tc.visible, jobID) {
						require.NoError(t, merr.Error(got.GetStatus()), "job %d", jobID)
						assert.Equal(t, jobID, got.GetJobInfo().GetJobId())
					} else {
						assert.True(t, proto.Equal(got, missing), "job %d", jobID)
					}
				}
			})
		}
	})

	t.Run("unrestricted_callers", func(t *testing.T) {
		coord.grant(t)
		for _, user := range []string{util.UserRoot, "operator"} {
			assert.Equal(t, []int64{11, 12, 13}, jobIDs(list(user, "tenant_a", "")), user)
			require.NoError(t, merr.Error(progress(user, 13).GetStatus()), user)
			assert.ErrorIs(t, merr.Error(progress(user, 404).GetStatus()), merr.ErrParameterInvalid, user)
		}
		coord.grant(t, statusAuthzGrant{"*", "*", refresh})
		assert.ErrorIs(t, merr.Error(progress("reader", 404).GetStatus()), merr.ErrParameterInvalid)
		disableAuthorizationForTest(t)
		assert.Equal(t, []int64{11, 12, 13}, jobIDs(list("no_roles", "tenant_a", "")))
		assert.ErrorIs(t, merr.Error(progress("no_roles", 404).GetStatus()), merr.ErrParameterInvalid,
			"without authorization an absent job keeps its error")
	})
}

func TestCompactionPlansAuthorization(t *testing.T) {
	coord := newStatusAuthzCoordinator(t)
	coord.compactions = map[int64]*milvuspb.GetCompactionPlansResponse{
		// A manual compaction of tenant_b.records.
		5: {Status: merr.Success(), State: commonpb.CompactionState_Executing, MergeInfos: []*milvuspb.CompactionMergeInfo{
			{PlanId: 501, TriggerId: 5, CollectionId: 41, Sources: []int64{1, 2}, Channel: "dml_0_41v0"},
			{PlanId: 502, TriggerId: 5, CollectionId: 41, Sources: []int64{3}, Channel: "dml_1_41v1"},
		}},
		// A manual compaction of tenant_c.other.
		6: {Status: merr.Success(), State: commonpb.CompactionState_Completed, MergeInfos: []*milvuspb.CompactionMergeInfo{
			{PlanId: 601, TriggerId: 6, CollectionId: 60, Sources: []int64{9}, FailureReason: "tenant_c detail"},
		}},
		// A compaction of a collection dropped since.
		7: {Status: merr.Success(), State: commonpb.CompactionState_Completed, MergeInfos: []*milvuspb.CompactionMergeInfo{
			{PlanId: 701, TriggerId: 7, CollectionId: 70, Sources: []int64{11}},
		}},
		// A task that names no owner, as DataCoord before v3.0.2 reports it.
		9: {Status: merr.Success(), State: commonpb.CompactionState_Completed, MergeInfos: []*milvuspb.CompactionMergeInfo{
			{PlanId: 901, TriggerId: 9},
		}},
		// A manual compaction without a collection plans every collection
		// under one compaction ID.
		10: {Status: merr.Success(), State: commonpb.CompactionState_Executing, MergeInfos: []*milvuspb.CompactionMergeInfo{
			{PlanId: 1001, TriggerId: 10, CollectionId: 41, Sources: []int64{21}},
			{PlanId: 1002, TriggerId: 10, CollectionId: 60, Sources: []int64{22}},
		}},
		// What a manual compaction that planned nothing returns.
		-1: {Status: merr.Success(), State: commonpb.CompactionState_Completed},
	}
	node := newStatusAuthzProxy(t, coord)
	compact := commonpb.ObjectPrivilege_PrivilegeCompaction
	plans := func(user string, req *milvuspb.GetCompactionPlansRequest) *milvuspb.GetCompactionPlansResponse {
		resp, err := node.GetCompactionStateWithPlans(userContext(user), req)
		require.NoError(t, err)
		return resp
	}
	byID := func(user string, id int64) *milvuspb.GetCompactionPlansResponse {
		return plans(user, &milvuspb.GetCompactionPlansRequest{CompactionID: id})
	}

	t.Run("by_id", func(t *testing.T) {
		for _, tc := range []struct {
			user    string
			grants  []statusAuthzGrant
			allowed []int64
			denied  []int64
		}{
			{"no_roles", nil, nil, []int64{5, 6, 7, 10}},
			{"reader", []statusAuthzGrant{{"tenant_a", "records", compact}}, nil, []int64{5, 6, 7, 10}},
			{"reader", []statusAuthzGrant{{"*", "*", commonpb.ObjectPrivilege_PrivilegeQuery}}, nil, []int64{5, 6, 7, 10}},
			{"reader", []statusAuthzGrant{{"tenant_b", "records", compact}}, []int64{5}, []int64{6, 7, 10}},
			{"reader", builtinGroup("tenant_b", "records", util.CollectionReadWritePrivileges), []int64{5}, []int64{6, 7, 10}},
			{"reader", []statusAuthzGrant{{"tenant_b", "*", compact}}, []int64{5}, []int64{6, 7, 10}},
			{"reader", []statusAuthzGrant{{"tenant_b", "records", compact}, {"tenant_c", "other", compact}}, []int64{5, 6, 10}, []int64{7}},
			// Callers that are not checked per collection.
			{"reader", []statusAuthzGrant{{"*", "*", compact}}, []int64{5, 6, 7, 9, 10}, nil},
			{"operator", nil, []int64{5, 6, 7, 9, 10}, nil},
			{util.UserRoot, nil, []int64{5, 6, 7, 9, 10}, nil},
		} {
			coord.grant(t, tc.grants...)
			for _, id := range tc.allowed {
				assert.True(t, proto.Equal(byID(tc.user, id), coord.compactions[id]), "%s %v: compaction %d", tc.user, tc.grants, id)
			}
			for _, id := range tc.denied {
				got := byID(tc.user, id)
				assert.ErrorIs(t, merr.Error(got.GetStatus()), merr.ErrPrivilegeNotPermitted, "%s %v: compaction %d", tc.user, tc.grants, id)
				assert.Empty(t, got.GetMergeInfos())
			}
			// Nothing to authorize: DataCoord's answer is returned as is.
			assert.Equal(t, commonpb.CompactionState_Completed, byID(tc.user, -1).GetState())
			unknown := byID(tc.user, 404)
			require.NoError(t, merr.Error(unknown.GetStatus()))
			assert.Equal(t, commonpb.CompactionState_UndefiedState, unknown.GetState())
		}
		coord.grant(t, statusAuthzGrant{"tenant_b", "*", compact})
		assert.ErrorIs(t, merr.Error(byID("reader", 9).GetStatus()), merr.ErrServiceUnavailable)
	})

	t.Run("by_name", func(t *testing.T) {
		coord.grant(t, statusAuthzGrant{"tenant_a", "records", compact})
		existing := plans("reader", &milvuspb.GetCompactionPlansRequest{DbName: "tenant_b", CollectionName: "records"})
		absent := plans("reader", &milvuspb.GetCompactionPlansRequest{DbName: "tenant_b", CollectionName: "absent"})
		assert.ErrorIs(t, merr.Error(existing.GetStatus()), merr.ErrPrivilegeNotPermitted)
		assert.Empty(t, existing.GetMergeInfos())
		assert.True(t, proto.Equal(existing, absent), "existing and missing collections must look the same: %v / %v", existing, absent)

		coord.grant(t, statusAuthzGrant{"tenant_b", "records", compact})
		// The database comes from the connection when the request names none.
		ctx := NewContextWithMetadata(context.Background(), "reader", "tenant_b")
		resp, err := node.GetCompactionStateWithPlans(ctx, &milvuspb.GetCompactionPlansRequest{CollectionName: "records"})
		require.NoError(t, err)
		require.NoError(t, merr.Error(resp.GetStatus()))
		assert.NotEmpty(t, resp.GetMergeInfos())

		// A collection without compactions is an empty answer, not a denial.
		coord.grant(t, statusAuthzGrant{"tenant_b", "restored", compact})
		none := plans("reader", &milvuspb.GetCompactionPlansRequest{DbName: "tenant_b", CollectionName: "restored"})
		require.NoError(t, merr.Error(none.GetStatus()))
		assert.Empty(t, none.GetMergeInfos())
	})

	t.Run("authorization_disabled", func(t *testing.T) {
		disableAuthorizationForTest(t)
		assert.True(t, proto.Equal(byID("no_roles", 6), coord.compactions[6]))
	})
}

func TestSegmentsInfoAuthorization(t *testing.T) {
	coord := newStatusAuthzCoordinator(t)
	coord.segments = map[int64]*datapb.SegmentInfo{
		1001: {ID: 1001, CollectionID: 41, InsertChannel: "dml_0_41v0", NumOfRows: 10},
		1002: {ID: 1002, CollectionID: 60, InsertChannel: "dml_0_60v0", NumOfRows: 20},
		// The collection of this segment was dropped.
		1003: {ID: 1003, CollectionID: 70, InsertChannel: "dml_0_70v0", NumOfRows: 30},
	}
	node := newStatusAuthzProxy(t, coord)
	stats := commonpb.ObjectPrivilege_PrivilegeGetStatistics
	for _, tc := range []struct {
		user   string
		grants []statusAuthzGrant
		ids    []int64
		err    error
	}{
		{"no_roles", nil, []int64{1001}, merr.ErrPrivilegeNotPermitted},
		{"reader", []statusAuthzGrant{{"tenant_b", "records", commonpb.ObjectPrivilege_PrivilegeQuery}}, []int64{1001}, merr.ErrPrivilegeNotPermitted},
		{"reader", []statusAuthzGrant{{"tenant_b", "records", stats}}, []int64{1001}, nil},
		// The request names tenant_b.records; the segments belong elsewhere.
		{"reader", []statusAuthzGrant{{"tenant_b", "records", stats}}, []int64{1002}, merr.ErrPrivilegeNotPermitted},
		{"reader", []statusAuthzGrant{{"tenant_b", "records", stats}}, []int64{1001, 1002}, merr.ErrPrivilegeNotPermitted},
		{"reader", []statusAuthzGrant{{"tenant_b", "*", stats}}, []int64{1001, 1003}, merr.ErrPrivilegeNotPermitted},
		{"reader", []statusAuthzGrant{{"tenant_b", "records", stats}}, []int64{1001, 9999}, merr.ErrSegmentNotFound},
		// Callers that are not checked per collection.
		{"reader", []statusAuthzGrant{{"*", "*", stats}}, []int64{1001, 1002, 1003}, nil},
		{"operator", nil, []int64{1001, 1002, 1003}, nil},
		{util.UserRoot, nil, []int64{1001, 1002, 1003}, nil},
	} {
		coord.grant(t, tc.grants...)
		resp, err := node.GetSegmentsInfo(userContext(tc.user), &internalpb.GetSegmentsInfoRequest{DbName: "tenant_b", CollectionID: 41, SegmentIDs: tc.ids})
		require.NoError(t, err)
		if tc.err != nil {
			assert.ErrorIs(t, merr.Error(resp.GetStatus()), tc.err, "%s %v: %v", tc.user, tc.grants, tc.ids)
			assert.Empty(t, resp.GetSegmentInfos())
			continue
		}
		require.NoError(t, merr.Error(resp.GetStatus()), "%s %v: %v", tc.user, tc.grants, tc.ids)
		assert.Len(t, resp.GetSegmentInfos(), len(tc.ids))
	}
}
