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

package meta

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// deleteGroupCleanup aborts (if non-terminal) then deletes a group. Used by
// tests as cleanup; production must go through ABORT/FAIL before Delete (M3).
func deleteGroupCleanup(t *testing.T, m *Meta, collectionID, groupID int64) {
	t.Helper()
	ctx := context.Background()
	group := m.GetSegmentChangeGroup(ctx, collectionID, groupID)
	if group == nil {
		return
	}
	if !group.IsTerminal() {
		aborted := group.Clone()
		aborted.State = model.SegmentChangeStateAborted
		require.NoError(t, m.UpdateSegmentChangeGroup(ctx, aborted))
		require.NoError(t, m.ReclaimSegmentChangeGroup(ctx, aborted))
	}
	require.NoError(t, m.DeleteSegmentChangeGroup(ctx, collectionID, groupID))
}

func TestMeta_AddGetSegmentChangeGroup(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	group := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))

	got := m.GetSegmentChangeGroup(ctx, 10, 1)
	require.NotNil(t, got)
	require.Equal(t, group, got)

	require.True(t, m.HasStagedSegment(ctx, 10, 1001))
	require.False(t, m.HasStagedSegment(ctx, 10, 9999))
	require.False(t, m.HasStagedSegment(ctx, 11, 1001), "member staged in another collection")

	bySegment := m.GetSegmentChangeGroupBySegmentID(ctx, 1001)
	require.NotNil(t, bySegment)
	require.Equal(t, int64(1), bySegment.GroupID)
	require.Nil(t, m.GetSegmentChangeGroupBySegmentID(ctx, 9999))

	groups := m.GetSegmentChangeGroupsByCollection(ctx, 10)
	require.Len(t, groups, 1)
	require.Empty(t, m.GetSegmentChangeGroupsByCollection(ctx, 11))
}

func TestChangeGroupProjectionIsCollectionScoped(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := t.Context()
	for _, id := range []int64{1, 2, 3} {
		g := NewTestGroup()
		g.GroupID, g.SourceJobID = id, id
		g.CollectionID = id
		g.NewSegmentIDs, g.SupersededSegmentIDs = []int64{100 + id}, nil
		require.NoError(t, m.AddSegmentChangeGroup(ctx, g))
		if id == 2 {
			g.State = model.SegmentChangeStateAborted
			require.NoError(t, m.UpdateSegmentChangeGroup(ctx, g))
		}
	}
	_, all := m.SelectSegmentsWithUnpublishedGroups(ctx, 1)
	require.Len(t, all, 1)
	require.EqualValues(t, 1, all[0].GroupID)
	_, all = m.SelectSegmentsWithUnpublishedGroups(ctx, 2)
	require.Len(t, all, 1)
	require.EqualValues(t, 2, all[0].GroupID)
}

func TestMeta_RowStatisticsExcludePrivateProducerOutputs(t *testing.T) {
	for _, source := range []model.SegmentChangeSource{
		model.SegmentChangeSourceImportJob, model.SegmentChangeSourceCopySegment,
		model.SegmentChangeSourceCDCReplicated, model.SegmentChangeSourceExternalRefresh,
	} {
		t.Run(source.String(), func(t *testing.T) {
			m, err := NewMemoryMeta(t)
			require.NoError(t, err)
			ctx := t.Context()
			for _, info := range []*datapb.SegmentInfo{
				{ID: 1001, CollectionID: 10, PartitionID: 100, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 300, IsInvisible: true},
				{ID: 2001, CollectionID: 10, PartitionID: 100, State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1, NumOfRows: 100},
			} {
				require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(info)))
			}
			group := NewTestGroup()
			group.Source, group.SupersededSegmentIDs = source, nil
			require.NoError(t, m.AddSegmentChangeGroup(ctx, group))
			for _, state := range []model.SegmentChangeState{model.SegmentChangeStateStaged, model.SegmentChangeStateReady, model.SegmentChangeStateAborted} {
				group.State = state
				if state != model.SegmentChangeStateStaged {
					require.NoError(t, m.UpdateSegmentChangeGroup(ctx, group))
				}
				require.EqualValues(t, 100, m.GetNumRowsOfCollection(ctx, 10))
				require.EqualValues(t, 100, m.GetNumRowsOfPartition(ctx, 10, 100))
			}
		})
	}
}

func TestMeta_AddSegmentChangeGroup_RejectsConflicts(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	group := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))

	// Duplicate group ID.
	dup := group.Clone()
	require.Error(t, m.AddSegmentChangeGroup(ctx, dup))

	// Same member staged by another group.
	other := group.Clone()
	other.GroupID = 2
	other.Source = model.SegmentChangeSourceImportJob
	require.Error(t, m.AddSegmentChangeGroup(ctx, other))

	// Invalid group rejected before any write.
	invalid := group.Clone()
	invalid.NewSegmentIDs = nil
	require.Error(t, m.AddSegmentChangeGroup(ctx, invalid))
}

func TestMeta_UpdateSegmentChangeGroup_Transitions(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	group := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))

	// Illegal direct STAGED -> COMMITTED must be rejected.
	illegal := group.Clone()
	illegal.State = model.SegmentChangeStateCommitted
	require.Error(t, m.UpdateSegmentChangeGroup(ctx, illegal))

	// STAGED -> READY.
	ready := group.Clone()
	ready.State = model.SegmentChangeStateReady
	ready.ReadyTS = 456
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready))
	require.True(t, m.HasStagedSegment(ctx, 10, 1001), "READY members are still staged")

	// READY -> COMMITTED is rejected on the STANDALONE path (the composite
	// publish must flip members visible and retire parents atomically).
	committed := ready.Clone()
	committed.State = model.SegmentChangeStateCommitted
	committed.CommitTS = 500
	require.Error(t, m.UpdateSegmentChangeGroup(ctx, committed),
		"COMMITTED must not be reachable via the standalone transition")

	// A terminal transition releases the staged index; use ABORTED as the
	// representative terminal state here (COMMITTED is composite-only).
	aborted := ready.Clone()
	aborted.State = model.SegmentChangeStateAborted
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, aborted))
	require.False(t, m.HasStagedSegment(ctx, 10, 1001), "terminal members leave the staged index")

	// Updating an unknown group fails.
	ghost := aborted.Clone()
	ghost.GroupID = 42
	require.Error(t, m.UpdateSegmentChangeGroup(ctx, ghost))
}

func TestMeta_DeleteSegmentChangeGroup(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	group := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))
	// Non-terminal groups may not be deleted directly (M3).
	require.Error(t, m.DeleteSegmentChangeGroup(ctx, 10, 1))
	deleteGroupCleanup(t, m, 10, 1)
	require.Nil(t, m.GetSegmentChangeGroup(ctx, 10, 1))
	require.False(t, m.HasStagedSegment(ctx, 10, 1001))
}

func TestMeta_DropSegmentChangeGroupsOfCollection(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	g1 := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g1))
	g2 := NewTestGroup()
	g2.GroupID = 2
	g2.NewSegmentIDs = []int64{1002}
	g2.SupersededSegmentIDs = []int64{2002} // disjoint from g1's superseded (anti-duplication)
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g2))

	require.NoError(t, m.DropSegmentChangeGroupsOfCollection(ctx, 10))
	require.Empty(t, m.GetSegmentChangeGroupsByCollection(ctx, 10))
	require.False(t, m.HasStagedSegment(ctx, 10, 1001))
	require.False(t, m.HasStagedSegment(ctx, 10, 1002))
}

// TestMeta_UpdateSegmentsInfoAndChangeGroups_Publish verifies the composite
// write: member visibility flip + superseded retirement + group COMMITTED land
// in ONE catalog txn, are reflected in memory, and survive a reload from the
// catalog.
func TestMeta_UpdateSegmentsInfoAndChangeGroups_Publish(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	// Seeded meta: staged member 1001 (invisible), superseded 2001 (visible).
	for _, seg := range []*SegmentInfo{
		NewSegmentInfo(&datapb.SegmentInfo{
			NumOfRows: 42,
			ID:        1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsInvisible: true,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 100}},
		}),
		NewSegmentInfo(&datapb.SegmentInfo{
			NumOfRows: 42,
			ID:        2001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 100}},
		}),
	} {
		require.NoError(t, m.AddSegment(ctx, seg))
	}

	group := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))

	assertProjection := func(wantID int64) {
		t.Helper()
		require.EqualValues(t, 42, m.GetNumRowsOfCollection(ctx, group.CollectionID))
		require.EqualValues(t, 42, m.GetNumRowsOfPartition(ctx, group.CollectionID, group.PartitionID))
		projection, err := m.LoadableProjection(ctx, group.CollectionID, nil)
		require.NoError(t, err)
		require.Len(t, projection, 1)
		require.Equal(t, wantID, projection[0].SegmentID)
	}
	assertProjection(2001)

	// Mark READY (the publish state machine requires READY -> COMMITTED), then
	// publish: flip member visible + commit_ts, drop superseded, COMMITTED.
	ready := group.Clone()
	ready.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready))
	assertProjection(2001)
	committed := ready.Clone()
	committed.State = model.SegmentChangeStateCommitted
	committed.CommitTS = 500
	err = m.UpdateSegmentsInfoAndChangeGroups(ctx,
		[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)},
		SetSegmentIsInvisible(1001, false),
		UpdateCommitTimestamp(1001, 500),
		UpdateStatusOperator(2001, commonpb.SegmentState_Dropped),
	)
	require.NoError(t, err)

	assertProjection(1001)

	member := m.GetSegment(ctx, 1001)
	require.NotNil(t, member)
	require.False(t, member.GetIsInvisible())
	require.Equal(t, uint64(500), member.GetCommitTimestamp())
	superseded := m.GetSegment(ctx, 2001)
	require.NotNil(t, superseded)
	require.Equal(t, commonpb.SegmentState_Dropped, superseded.GetState())
	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(ctx, 10, 1).State)
	require.False(t, m.HasStagedSegment(ctx, 10, 1001))

	// Reload from catalog: group state and reverse indexes must round-trip.
	byID, stagedIndex, supersededIndex, err := m.loadSegmentChangeGroups(ctx)
	require.NoError(t, err)
	require.Equal(t, model.SegmentChangeStateCommitted, byID[1].State)
	require.Empty(t, stagedIndex)
	require.Empty(t, supersededIndex, "COMMITTED group releases its superseded references")
}

// TestMeta_UpdateSegmentsInfoAndChangeGroupsAndDataView_Publish verifies the
// batch atomic publication write (PR-A): SegmentMeta operators + group COMMITTED
// + a DataView snapshot (compact_version +1, members in / superseded out) all
// land in ONE catalog txn and are observable on both the SegmentMeta side and
// the DataView manager side.
func TestMeta_UpdateSegmentsInfoAndChangeGroupsAndDataView_Publish(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	dataViewCatalog := m.Catalog
	dv := dataview.NewManager(dataViewCatalog, nil)
	m.DataViewManager = dv
	_, err = dv.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 10, VChannels: []string{"ch-1"}})
	require.NoError(t, err)

	// Seeded meta: staged member 1001 (invisible), superseded 2001 (visible).
	for _, seg := range []*SegmentInfo{
		NewSegmentInfo(&datapb.SegmentInfo{
			NumOfRows: 42,
			ID:        1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsInvisible: true,
		}),
		NewSegmentInfo(&datapb.SegmentInfo{
			NumOfRows: 42,
			ID:        2001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		}),
	} {
		require.NoError(t, m.AddSegment(ctx, seg))
	}

	group := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))
	ready := group.Clone()
	ready.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready))

	// Prepare the post-publish snapshot under the DataView Collection lock.
	view, commitView, abortView, err := dv.PublishChange(ctx, dataview.ChangeGroupDataViewEvent{
		CollectionID: 10,
		NewSegments: []dataview.LoadableSegment{
			{SegmentID: 1001, VChannel: "ch-1", PartitionID: 100, ManifestVersion: 5, RowNum: 42},
		},
		SupersededSegmentIDs: []int64{2001},
	})
	require.NoError(t, err)
	require.NotNil(t, view)

	// Publish: member flip + commit_ts + superseded Dropped + group COMMITTED +
	// the DataView snapshot, in one composite write.
	committed := ready.Clone()
	committed.State = model.SegmentChangeStateCommitted
	committed.CommitTS = 500
	err = m.UpdateSegmentsInfoAndChangeGroupsAndDataView(ctx, view,
		[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)},
		SetSegmentIsInvisible(1001, false),
		UpdateCommitTimestamp(1001, 500),
		UpdateStatusOperator(2001, commonpb.SegmentState_Dropped),
	)
	require.NoError(t, err)
	commitView()

	// SegmentMeta side: member visible, superseded retired, group terminal.
	member := m.GetSegment(ctx, 1001)
	require.NotNil(t, member)
	require.False(t, member.GetIsInvisible())
	require.Equal(t, uint64(500), member.GetCommitTimestamp())
	superseded := m.GetSegment(ctx, 2001)
	require.NotNil(t, superseded)
	require.Equal(t, commonpb.SegmentState_Dropped, superseded.GetState())
	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(ctx, 10, 1).State)
	require.False(t, m.HasStagedSegment(ctx, 10, 1001))

	// DataView side: one snapshot with the member in, the parent out, and only
	// compact_version advanced.
	ref, err := dv.Latest(ctx, 10)
	require.NoError(t, err)
	require.NotNil(t, ref)
	defer ref.Deref()
	latest := ref.DataView()
	require.Equal(t, &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 1}, latest.GetDataVersion())
	partition := latest.GetShards()[0].GetPartitions()[0]
	require.Equal(t, []int64{1001}, partition.GetSegmentIds())
	require.Equal(t, []int64{5}, partition.GetSegmentManifestVersions())
	stats, ok := ref.Stats(1001)
	require.True(t, ok, "published member carries its RowNum footprint")
	require.Equal(t, int64(42), stats.RowNum)

	// The snapshot is durably persisted: reload lists both the skeleton (1,0)
	// and the published (1,1) version.
	views, err := metastore.ListDataViews(ctx, dataViewCatalog)
	require.NoError(t, err)
	require.Len(t, views, 2)
	require.NotNil(t, abortView)

	// Reload group table from catalog: COMMITTED round-trips, indexes released.
	byID, stagedIndex, supersededIndex, err := m.loadSegmentChangeGroups(ctx)
	require.NoError(t, err)
	require.Equal(t, model.SegmentChangeStateCommitted, byID[1].State)
	require.Empty(t, stagedIndex)
	require.Empty(t, supersededIndex)
}

// TestMeta_UpdateSegmentsInfoAndChangeGroupsAndDataView_DataViewOnly verifies
// the write persists a DataView snapshot even when there are no segment
// mutations and no group actions (a snapshot-only composite write).
func TestMeta_UpdateSegmentsInfoAndChangeGroupsAndDataView_DataViewOnly(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	dataViewCatalog := m.Catalog
	view := &viewpb.DataViewOfCollection{
		CollectionId: 10,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 1},
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel: "ch-1",
			Partitions: []*viewpb.DataViewOfPartition{{
				PartitionId:             100,
				SegmentIds:              []int64{1001},
				SegmentManifestVersions: []int64{0},
			}},
		}},
	}
	err = m.UpdateSegmentsInfoAndChangeGroupsAndDataView(ctx, view, nil)
	require.NoError(t, err)

	views, err := metastore.ListDataViews(ctx, dataViewCatalog)
	require.NoError(t, err)
	require.Len(t, views, 1)
	require.Equal(t, int64(10), views[0].GetCollectionId())
	require.Equal(t, int64(1), views[0].GetDataVersion().GetCompactVersion())
}

func TestMeta_UpdateSegmentsInfoAndChangeGroups_RejectsForeignActions(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	err = m.UpdateSegmentsInfoAndChangeGroups(ctx,
		[]metastore.UpdateAction{metastore.UpdateSegment(&datapb.SegmentInfo{ID: 1})},
	)
	require.Error(t, err)
}

// TestMeta_GetSegmentChangeGroupByReferencedSegment verifies M4: the
// any-reference query covers both staged members and superseded parents.
func TestMeta_GetSegmentChangeGroupByReferencedSegment(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	group := NewTestGroup() // new=[1001], superseded=[2001]
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))

	// Staged member.
	require.NotNil(t, m.GetSegmentChangeGroupByReferencedSegment(ctx, 1001))
	require.True(t, m.HasReferencedSegment(ctx, 10, 1001))
	// Superseded parent — covered by the any-reference API, not by the
	// member-only API.
	require.NotNil(t, m.GetSegmentChangeGroupByReferencedSegment(ctx, 2001))
	require.True(t, m.HasReferencedSegment(ctx, 10, 2001))
	require.Nil(t, m.GetSegmentChangeGroupBySegmentID(ctx, 2001), "member-only query must not see superseded parents")
	require.False(t, m.HasStagedSegment(ctx, 10, 2001))

	require.Nil(t, m.GetSegmentChangeGroupByReferencedSegment(ctx, 9999))
	require.False(t, m.HasReferencedSegment(ctx, 10, 9999))
	require.False(t, m.HasReferencedSegment(ctx, 11, 2001), "claim is collection-scoped")
}

// composite write enforces the anti-duplication invariant on UNREGISTERED
// (creation) groups and the fixed-member-set invariant on REGISTERED
// (transition) groups — no defensive gap on the composite creation path.
func TestMeta_UpdateSegmentsInfoAndChangeGroups_OwnershipChecks(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	for _, seg := range []*SegmentInfo{
		NewSegmentInfo(&datapb.SegmentInfo{
			NumOfRows: 42,
			ID:        2001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		}),
	} {
		require.NoError(t, m.AddSegment(ctx, seg))
	}

	create := func(g *model.SegmentChangeGroup) error {
		return m.UpdateSegmentsInfoAndChangeGroups(ctx,
			[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(g)})
	}

	t.Run("composite creation with a conflicting superseded parent is rejected", func(t *testing.T) {
		g1 := NewTestGroup() // new=[1001], superseded=[2001]
		require.NoError(t, create(g1))

		g2 := g1.Clone()
		g2.GroupID = 2
		g2.NewSegmentIDs = []int64{1002}
		// Same superseded parent as g1 — must be rejected even via the composite.
		require.Error(t, create(g2), "composite creation must not bypass anti-duplication")
		require.Nil(t, m.GetSegmentChangeGroup(ctx, 10, 2), "conflicting group must not be registered")
		deleteGroupCleanup(t, m, 10, 1)
	})

	t.Run("composite transition with a changed member set is rejected", func(t *testing.T) {
		g1 := NewTestGroup()
		require.NoError(t, create(g1))
		ready := g1.Clone()
		ready.State = model.SegmentChangeStateReady
		require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready))

		// READY with a smuggled extra member — must be rejected.
		forged := ready.Clone()
		forged.NewSegmentIDs = []int64{1001, 1002}
		require.Error(t, create(forged), "composite transition must not change the member set")
		deleteGroupCleanup(t, m, 10, 1)
	})

	t.Run("composite transition skipping READY is rejected", func(t *testing.T) {
		g1 := NewTestGroup()
		require.NoError(t, create(g1))
		committed := g1.Clone()
		committed.State = model.SegmentChangeStateCommitted
		require.Error(t, create(committed), "STAGED -> COMMITTED is not a legal transition")
		deleteGroupCleanup(t, m, 10, 1)
	})
}

// TestMeta_UpdateSegmentsInfoAndChangeGroups_MissingMemberFails verifies C3: an
// operator whose target segment is absent from meta must fail the whole
// composite write (the group must NOT reach a terminal state while its members
// are gone and superseded parents unretired).
func TestMeta_UpdateSegmentsInfoAndChangeGroups_MissingMemberFails(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	// Member 1001 is intentionally NOT added to meta.
	group := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))

	ready := group.Clone()
	ready.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready))

	committed := ready.Clone()
	committed.State = model.SegmentChangeStateCommitted
	err = m.UpdateSegmentsInfoAndChangeGroups(ctx,
		[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)},
		SetSegmentIsInvisible(1001, false),
	)
	require.Error(t, err, "publish with an absent member must fail the txn, not write group COMMITTED")
	require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(ctx, 10, 1).State,
		"group must stay READY, not reach a terminal state")
}

// TestMeta_UpdateSegmentsInfoAndChangeGroups_SupersededAlreadyDropped verifies
// that a publish whose superseded parent is ALREADY Dropped still succeeds:
// UpdateStatusOperator returns false for the already-reached state (idempotent
// skip), which must not fail the whole txn (the C3 member-presence check is
// scoped to members, not superseded).
func TestMeta_UpdateSegmentsInfoAndChangeGroups_SupersededAlreadyDropped(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		NumOfRows: 42,
		ID:        1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsInvisible: true,
	})))
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		NumOfRows: 42,
		ID:        2001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
	})))

	group := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))
	ready := group.Clone()
	ready.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready))

	// Superseded parent already dropped by an external path before publish.
	require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateStatusOperator(2001, commonpb.SegmentState_Dropped)))

	committed := ready.Clone()
	committed.State = model.SegmentChangeStateCommitted
	committed.CommitTS = 500
	err = m.UpdateSegmentsInfoAndChangeGroups(ctx,
		[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)},
		SetSegmentIsInvisible(1001, false),
		UpdateCommitTimestamp(1001, 500),
		UpdateStatusOperator(2001, commonpb.SegmentState_Dropped), // already Dropped -> idempotent skip
	)
	require.NoError(t, err, "already-dropped superseded parent must not fail the publish")
	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(ctx, 10, 1).State)
}

// TestMeta_LoadSegmentChangeGroups_L0ExemptionPersistedStable verifies C11: the
// L0-exemption is decided at registration and PERSISTED, so recovery is stable
// even after the L0 parent is GC'd from SegmentMeta — identical persisted bytes
// must not flip from conflict-free into a startup error.
func TestMeta_LoadSegmentChangeGroups_L0ExemptionPersistedStable(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		NumOfRows: 42,
		ID:        4001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0,
	})))

	g1 := NewTestGroup()
	g1.GroupID = 1
	g1.SupersededSegmentIDs = []int64{4001}
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g1))
	g2 := g1.Clone()
	g2.GroupID = 2
	g2.NewSegmentIDs = []int64{1002}
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g2))
	require.Equal(t, []int64{4001}, g1.SupersededL0SegmentIDs, "exemption must be persisted at registration")

	// Simulate GC of the L0 parent after the groups were persisted: identical
	// bytes must reload without a conflict.
	unlock := m.LockSegments(4001)
	m.Segments.DropSegment(4001)
	unlock()

	byID, staged, superseded, err := m.loadSegmentChangeGroups(ctx)
	require.NoError(t, err, "GC'd L0 parent must not flip persisted groups into a recovery conflict")
	require.Len(t, byID, 2)
	require.Equal(t, map[int64]int64{1001: 1, 1002: 2}, staged, "members stay staged")
	require.Empty(t, superseded, "L0-exempt superseded parents are never indexed")
}

// TestMeta_PublishRequiresVisibleMembers verifies chyezh#1/#2b: a COMMITTED
// composite publish must actually flip its members visible — a member whose
// flip was discarded by a stale save-binlog-paths operation, or a member in
// the pack that was never flipped, must fail the write instead of persisting
// the terminal marker with no visible replacement.
func TestMeta_PublishRequiresVisibleMembers(t *testing.T) {
	ctx := context.Background()
	newMetaWithGroup := func() (*Meta, *model.SegmentChangeGroup) {
		m, err := NewMemoryMeta(t)
		require.NoError(t, err)
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			NumOfRows: 42,
			ID:        1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsInvisible: true,
		})))
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			NumOfRows: 42,
			ID:        2001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		})))
		group := NewTestGroup()
		require.NoError(t, m.AddSegmentChangeGroup(ctx, group))
		ready := group.Clone()
		ready.State = model.SegmentChangeStateReady
		require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready))
		return m, ready
	}

	t.Run("member flip discarded by stale save-binlog (chyezh#1)", func(t *testing.T) {
		m, ready := newMetaWithGroup()
		committed := ready.Clone()
		committed.State = model.SegmentChangeStateCommitted
		err := m.UpdateSegmentsInfoAndChangeGroups(ctx,
			[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)},
			SetSegmentIsInvisible(1001, false),
			UpdateBinlogsFromSaveBinlogPathsOperator(1001, nil, nil, nil, nil), // stale on the member
		)
		require.Error(t, err, "stale op discarding a member's flip must fail the publish")
		require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(ctx, 10, 1).State)
	})

	t.Run("member in pack but never flipped (chyezh#2b)", func(t *testing.T) {
		m, ready := newMetaWithGroup()
		committed := ready.Clone()
		committed.State = model.SegmentChangeStateCommitted
		err := m.UpdateSegmentsInfoAndChangeGroups(ctx,
			[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)},
			UpdateCommitTimestamp(1001, 500), // member in pack, IsInvisible still true
		)
		require.Error(t, err, "COMMITTED with an unflipped member must fail")
		require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(ctx, 10, 1).State)
	})
}

// TestMeta_UpdateSegmentChangeGroup_CommittedOnlyViaComposite verifies
// chyezh#2a: the standalone transition path rejects COMMITTED — publication
// must go through UpdateSegmentsInfoAndChangeGroups.
func TestMeta_UpdateSegmentChangeGroup_CommittedOnlyViaComposite(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	group := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))
	ready := group.Clone()
	ready.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready))

	committed := ready.Clone()
	committed.State = model.SegmentChangeStateCommitted
	err = m.UpdateSegmentChangeGroup(ctx, committed)
	require.Error(t, err, "COMMITTED must not be reachable via the standalone transition")
	require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(ctx, 10, 1).State)
}

// TestMeta_LoadSegmentChangeGroups_InvalidStateFailsClosed verifies C34: a
// persisted record with an out-of-range State is rejected at recovery
// (UnmarshalSegmentChangeGroup validates), so its members cannot be orphaned
// and re-claimed by a second group.
func TestMeta_LoadSegmentChangeGroups_InvalidStateFailsClosed(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	g1 := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g1))

	// A group with otherwise-valid fields but an out-of-range State, persisted
	// directly (bypassing write-time Validate, as a corrupt write/downgrade would).
	invalid := &model.SegmentChangeGroup{
		GroupID:       5,
		CollectionID:  10,
		Source:        model.SegmentChangeSourceMixCompaction,
		State:         model.SegmentChangeState(99),
		NewSegmentIDs: []int64{1001},
	}
	require.NoError(t, m.Catalog.Update(ctx, metastore.SaveSegmentChangeGroup(invalid)))

	_, _, _, err = m.loadSegmentChangeGroups(ctx)
	require.Error(t, err, "an out-of-range-state persisted group must fail recovery")
}

// TestMeta_LoadSegmentChangeGroups_ZeroGroupFailsClosed verifies C14: a
// persisted record that decodes to a zero-valued group (e.g. "{}" or "null")
// must fail recovery, not be silently dropped — dropping it would orphan its
// staged members with no owner.
func TestMeta_LoadSegmentChangeGroups_ZeroGroupFailsClosed(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	g1 := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g1))

	// Forge a zero-valued group record, simulating a persisted "{}" that
	// unmarshals without error but carries no identity.
	require.NoError(t, m.Catalog.Update(ctx, metastore.SaveSegmentChangeGroup(&model.SegmentChangeGroup{})))

	_, _, _, err = m.loadSegmentChangeGroups(ctx)
	require.Error(t, err, "a zero-valued persisted group must fail recovery, not be skipped")
}

// TestMeta_UpdateSegmentsInfoAndChangeGroups_SaveBinlogStale verifies C15/C16:
// a stale save-binlog-paths update composed with group actions neither panics
// (target absent from the pack) nor fails the write (errIgnoredSegmentMetaOperation);
// the group actions still persist so the group record converges.
func TestMeta_UpdateSegmentsInfoAndChangeGroups_SaveBinlogStale(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	t.Run("absent target does not panic (C15)", func(t *testing.T) {
		group := NewTestGroup()
		require.NoError(t, m.AddSegmentChangeGroup(ctx, group))

		// A save-binlog-paths operator whose target does not exist in meta at
		// all. Before C15 this reached updateSegmentPack.Validate's panic.
		require.NotPanics(t, func() {
			err := m.UpdateSegmentsInfoAndChangeGroups(ctx,
				[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(group.Clone())},
				UpdateBinlogsFromSaveBinlogPathsOperator(777777, nil, nil, nil, nil),
			)
			require.NoError(t, err)
		})
		require.NotNil(t, m.GetSegmentChangeGroup(ctx, 10, 1), "group action must still persist")
	})

	t.Run("already-flushed target maps to no-op (C16)", func(t *testing.T) {
		// Keep the stale target independent of group 1 from the prior subtest.
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			NumOfRows: 42,
			ID:        1004, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		})))
		group := NewTestGroup()
		group.GroupID = 2 // distinct from the first subtest's group 1
		group.NewSegmentIDs = []int64{1003}
		group.SupersededSegmentIDs = []int64{2002}
		require.NoError(t, m.AddSegmentChangeGroup(ctx, group))

		// A stale save-binlog-paths on an already-flushed segment returns
		// errIgnoredSegmentMetaOperation; the composite must drop the stale
		// segment, its binlogs included, and still persist the group action,
		// returning nil.
		ready := group.Clone()
		ready.State = model.SegmentChangeStateReady
		stale := []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 1}}}}
		err := m.UpdateSegmentsInfoAndChangeGroups(ctx,
			[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(ready)},
			UpdateBinlogsFromSaveBinlogPathsOperator(1004, stale, nil, nil, nil),
		)
		require.NoError(t, err)
		require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(ctx, 10, 2).State)
		stored, err := metastore.ListSegments(ctx, m.Catalog, 10, "")
		require.NoError(t, err)
		for _, segment := range stored {
			if segment.GetID() == 1004 {
				require.Empty(t, segment.GetBinlogs(), "the stale binlogs are not written")
			}
		}
	})
}

// TestMeta_UpdateSegmentChangeGroup_PreservesL0Exemption verifies C17: a caller
// that rebuilds the group from its own job/plan state (without the meta-stamped
// SupersededL0SegmentIDs) can still transition the group, and the stored
// exemption decision is preserved on the saved record.
func TestMeta_UpdateSegmentChangeGroup_PreservesL0Exemption(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		NumOfRows: 42,
		ID:        4001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0,
	})))

	group := NewTestGroup()
	group.SupersededSegmentIDs = []int64{4001}
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))
	require.Equal(t, []int64{4001}, m.GetSegmentChangeGroup(ctx, 10, 1).SupersededL0SegmentIDs,
		"exemption stamped at registration")

	// Caller-rebuilt READY record without the meta-owned field.
	ready := &model.SegmentChangeGroup{
		GroupID:              1,
		Source:               model.SegmentChangeSourceMixCompaction,
		CollectionID:         10,
		State:                model.SegmentChangeStateReady,
		NewSegmentIDs:        []int64{1001},
		SupersededSegmentIDs: []int64{4001},
	}
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready), "transition must not fail on the meta-owned field")
	got := m.GetSegmentChangeGroup(ctx, 10, 1)
	require.Equal(t, model.SegmentChangeStateReady, got.State)
	require.Equal(t, []int64{4001}, got.SupersededL0SegmentIDs, "stored decision must be preserved")
}

// TestMeta_UpdateSegmentChangeGroup_PreservesImmutableFields verifies C25: a
// caller-rebuilt group that zeroes the record-owned immutable fields must not
// wipe them on transition — PartitionID/SourceJobID/CreateTS survive.
func TestMeta_UpdateSegmentChangeGroup_PreservesImmutableFields(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	group := NewTestGroup() // PartitionID=100, SourceJobID=999, CreateTS=123
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))

	// Caller-rebuilt READY record that only carries State + members.
	ready := &model.SegmentChangeGroup{
		GroupID:              1,
		Source:               model.SegmentChangeSourceMixCompaction,
		CollectionID:         10,
		State:                model.SegmentChangeStateReady,
		NewSegmentIDs:        []int64{1001},
		SupersededSegmentIDs: []int64{2001},
	}
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready))
	got := m.GetSegmentChangeGroup(ctx, 10, 1)
	require.Equal(t, int64(100), got.PartitionID, "PartitionID must be preserved from the stored record")
	require.Equal(t, int64(999), got.SourceJobID, "SourceJobID must be preserved")
	require.Equal(t, int64(123), got.CreateTS, "CreateTS must be preserved (staging-timeout sweeps depend on it)")
	require.Equal(t, model.SegmentChangeStateReady, got.State)
}

// TestMeta_UpdateSegmentsInfoAndChangeGroups_PreservesImmutableFields verifies
// A (chyezh): the composite transition path writes the merged record back, so
// a caller-rebuilt group cannot zero the record-owned immutable fields.
func TestMeta_UpdateSegmentsInfoAndChangeGroups_PreservesImmutableFields(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	group := NewTestGroup() // PartitionID=100, SourceJobID=999, CreateTS=123
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))

	// Caller-rebuilt READY record that only carries State + members.
	ready := &model.SegmentChangeGroup{
		GroupID:              1,
		Source:               model.SegmentChangeSourceMixCompaction,
		CollectionID:         10,
		State:                model.SegmentChangeStateReady,
		NewSegmentIDs:        []int64{1001},
		SupersededSegmentIDs: []int64{2001},
	}
	err = m.UpdateSegmentsInfoAndChangeGroups(ctx,
		[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(ready)},
	)
	require.NoError(t, err)
	got := m.GetSegmentChangeGroup(ctx, 10, 1)
	require.Equal(t, int64(100), got.PartitionID, "PartitionID must be preserved via the composite transition")
	require.Equal(t, int64(999), got.SourceJobID, "SourceJobID must be preserved via the composite transition")
	require.Equal(t, int64(123), got.CreateTS, "CreateTS must be preserved via the composite transition")
	require.Equal(t, model.SegmentChangeStateReady, got.State)

	// Persistence round-trip: reload must also carry the immutable fields.
	byID, _, _, err := m.loadSegmentChangeGroups(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(100), byID[1].PartitionID)
	require.Equal(t, int64(999), byID[1].SourceJobID)
	require.Equal(t, int64(123), byID[1].CreateTS)
}

// TestMeta_PublishRequiresSupersededRetired verifies C (chyezh): a COMMITTED
// composite publish must retire every superseded parent, or it fails instead
// of leaving old and new segments both visible.
func TestMeta_PublishRequiresSupersededRetired(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		NumOfRows: 42,
		ID:        1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsInvisible: true,
	})))
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		NumOfRows: 42,
		ID:        2001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
	})))

	group := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))
	ready := group.Clone()
	ready.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready))

	// Publish flips the member but never retires the superseded parent.
	committed := ready.Clone()
	committed.State = model.SegmentChangeStateCommitted
	err = m.UpdateSegmentsInfoAndChangeGroups(ctx,
		[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)},
		SetSegmentIsInvisible(1001, false),
	)
	require.Error(t, err, "COMMITTED without retiring superseded parents must fail")
	require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(ctx, 10, 1).State)

	// With the parent retired by this write, the publish succeeds.
	err = m.UpdateSegmentsInfoAndChangeGroups(ctx,
		[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)},
		SetSegmentIsInvisible(1001, false),
		UpdateStatusOperator(2001, commonpb.SegmentState_Dropped),
	)
	require.NoError(t, err)
	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(ctx, 10, 1).State)
}

// TestMeta_PublishSupersededParentGcResidue verifies tedxu's finding: a
// superseded parent removed from meta entirely by the drop/truncate + GC cycle
// while the group was staged is already retired — the publish must succeed, not
// fail with a spurious "must be retired" error.
func TestMeta_PublishSupersededParentGcResidue(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		NumOfRows: 42,
		ID:        1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsInvisible: true,
	})))
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		NumOfRows: 42,
		ID:        2001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
	})))

	group := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))
	ready := group.Clone()
	ready.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready))

	// Simulate the drop/truncate + GC cycle removing the superseded parent
	// from meta while the group sits READY.
	unlock := m.LockSegments(2001)
	m.Segments.DropSegment(2001)
	unlock()

	committed := ready.Clone()
	committed.State = model.SegmentChangeStateCommitted
	err = m.UpdateSegmentsInfoAndChangeGroups(ctx,
		[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)},
		SetSegmentIsInvisible(1001, false),
	)
	require.NoError(t, err, "a GC'd superseded parent is already retired and must not fail the publish")
	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(ctx, 10, 1).State)
}

// TestMeta_UpdateSegmentsInfoAndChangeGroups_DuplicateGroupID verifies C18: two
// ActionUpdate actions with the same groupID (differing collectionID and
// members) in ONE composite write are rejected — otherwise both persist under
// two collection prefixes and recovery bricks on duplicate group IDs.
func TestMeta_UpdateSegmentsInfoAndChangeGroups_DuplicateGroupID(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	g1 := NewTestGroup()
	g2 := g1.Clone()
	g2.GroupID = 1 // same groupID
	g2.CollectionID = 11
	g2.NewSegmentIDs = []int64{3001}
	g2.SupersededSegmentIDs = []int64{4002}

	err = m.UpdateSegmentsInfoAndChangeGroups(ctx,
		[]metastore.UpdateAction{
			metastore.SaveSegmentChangeGroup(g1),
			metastore.SaveSegmentChangeGroup(g2),
		},
	)
	require.Error(t, err, "duplicate groupID in one composite write must be rejected")
	require.Nil(t, m.GetSegmentChangeGroup(ctx, 10, 1))
	require.Nil(t, m.GetSegmentChangeGroup(ctx, 11, 1))
}

// TestMeta_UpdateSegmentsInfoAndChangeGroups_OneTxnConflictingCreates verifies
// N1: two conflicting new groups in the SAME composite txn are rejected —
// sibling group actions must see each other's claims, not only the in-memory
// indexes.
func TestMeta_UpdateSegmentsInfoAndChangeGroups_OneTxnConflictingCreates(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	for _, seg := range []*SegmentInfo{
		NewSegmentInfo(&datapb.SegmentInfo{
			NumOfRows: 42,
			ID:        2001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		}),
	} {
		require.NoError(t, m.AddSegment(ctx, seg))
	}

	g1 := NewTestGroup() // new=[1001], superseded=[2001]
	g2 := g1.Clone()
	g2.GroupID = 2
	g2.NewSegmentIDs = []int64{1002}
	// g2 claims the same superseded parent as g1, in the SAME txn.
	err = m.UpdateSegmentsInfoAndChangeGroups(ctx,
		[]metastore.UpdateAction{
			metastore.SaveSegmentChangeGroup(g1),
			metastore.SaveSegmentChangeGroup(g2),
		},
	)
	require.Error(t, err, "sibling group actions in one txn must see each other's claims")
	require.Nil(t, m.GetSegmentChangeGroup(ctx, 10, 1), "whole txn must abort on conflict")
	require.Nil(t, m.GetSegmentChangeGroup(ctx, 10, 2))
}

// TestMeta_UpdateSegmentChangeGroup_MemberSetFixed verifies M2 on the standalone
// path: a legal state transition may not change the member set.
func TestMeta_UpdateSegmentChangeGroup_MemberSetFixed(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	group := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))

	ready := group.Clone()
	ready.State = model.SegmentChangeStateReady
	ready.SupersededSegmentIDs = []int64{9999} // smuggled superseded
	require.Error(t, m.UpdateSegmentChangeGroup(ctx, ready), "member set must be fixed at registration")
}

// TestMeta_DeleteSegmentChangeGroup_TerminalGuard verifies M3: only terminal
// groups may be deleted; deleting a missing group is an idempotent no-op.
func TestMeta_DeleteSegmentChangeGroup_TerminalGuard(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	group := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))

	// Deleting a STAGED group is rejected.
	require.Error(t, m.DeleteSegmentChangeGroup(ctx, 10, 1))
	require.NotNil(t, m.GetSegmentChangeGroup(ctx, 10, 1))

	// ABORT then delete succeeds.
	aborted := group.Clone()
	aborted.State = model.SegmentChangeStateAborted
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, aborted))
	require.NoError(t, m.DeleteSegmentChangeGroup(ctx, 10, 1))
	require.Nil(t, m.GetSegmentChangeGroup(ctx, 10, 1))

	// Deleting a missing group is a no-op success.
	require.NoError(t, m.DeleteSegmentChangeGroup(ctx, 10, 1))
}

func TestMeta_UpdateSegmentsInfoAndChangeGroups_GroupOnlyWrite(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	group := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))

	// A group-only composite write (no segment operators) must still persist
	// the group action: this is the STAGED->READY path used before publish.
	ready := group.Clone()
	ready.State = model.SegmentChangeStateReady
	ready.ReadyTS = 456
	err = m.UpdateSegmentsInfoAndChangeGroups(ctx,
		[]metastore.UpdateAction{metastore.SaveSegmentChangeGroup(ready)},
	)
	require.NoError(t, err)
	require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(ctx, 10, 1).State)
	require.True(t, m.HasStagedSegment(ctx, 10, 1001), "READY members are still staged")
}

// TestMeta_AddSegmentChangeGroup_AntiDuplication enforces the invariant that an
// L1/L2 segment may be referenced (member or superseded) by at most one ALIVE
// group per collection; otherwise a double publish would expose the same rows
// under two visible outputs.
func TestMeta_AddSegmentChangeGroup_AntiDuplication(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	for _, seg := range []*SegmentInfo{
		NewSegmentInfo(&datapb.SegmentInfo{
			NumOfRows: 42,
			ID:        2001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		}),
		NewSegmentInfo(&datapb.SegmentInfo{
			NumOfRows: 42,
			ID:        3001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		}),
		// L0 superseded parent, used for the L0 exemption below.
		NewSegmentInfo(&datapb.SegmentInfo{
			NumOfRows: 42,
			ID:        4001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0,
		}),
	} {
		require.NoError(t, m.AddSegment(ctx, seg))
	}

	base := NewTestGroup() // new=[1001], superseded=[2001]

	t.Run("two alive groups superseding the same L1 parent are rejected", func(t *testing.T) {
		require.NoError(t, m.AddSegmentChangeGroup(ctx, base))
		overlap := base.Clone()
		overlap.GroupID = 2
		overlap.Source = model.SegmentChangeSourceForceMerge
		overlap.NewSegmentIDs = []int64{1002}
		overlap.SupersededSegmentIDs = []int64{2001} // same parent as group 1
		require.Error(t, m.AddSegmentChangeGroup(ctx, overlap), "duplicate data replacement must be rejected")
		deleteGroupCleanup(t, m, 10, 1)
	})

	t.Run("new member cannot be another group's superseded", func(t *testing.T) {
		parent := base.Clone()
		parent.GroupID = 2
		parent.SupersededSegmentIDs = []int64{3001}
		parent.NewSegmentIDs = []int64{1002}
		require.NoError(t, m.AddSegmentChangeGroup(ctx, parent))

		child := base.Clone()
		child.GroupID = 3
		child.NewSegmentIDs = []int64{3001} // 3001 is parent's superseded
		child.SupersededSegmentIDs = nil
		require.Error(t, m.AddSegmentChangeGroup(ctx, child))
		deleteGroupCleanup(t, m, 10, 2)
	})

	t.Run("superseded cannot be another group's staged member", func(t *testing.T) {
		member := base.Clone()
		member.GroupID = 2
		member.NewSegmentIDs = []int64{1001}
		member.SupersededSegmentIDs = nil
		require.NoError(t, m.AddSegmentChangeGroup(ctx, member))

		retire := base.Clone()
		retire.GroupID = 3
		retire.NewSegmentIDs = []int64{1002}
		retire.SupersededSegmentIDs = []int64{1001} // 1001 is member's new_segment
		require.Error(t, m.AddSegmentChangeGroup(ctx, retire))
		deleteGroupCleanup(t, m, 10, 2)
	})

	t.Run("L0 superseded is exempt from uniqueness", func(t *testing.T) {
		g1 := base.Clone()
		g1.GroupID = 2
		g1.SupersededSegmentIDs = []int64{4001} // L0 parent
		require.NoError(t, m.AddSegmentChangeGroup(ctx, g1))
		g2 := base.Clone()
		g2.GroupID = 3
		g2.NewSegmentIDs = []int64{1002}        // distinct member
		g2.SupersededSegmentIDs = []int64{4001} // same L0 parent, allowed
		require.NoError(t, m.AddSegmentChangeGroup(ctx, g2))
		deleteGroupCleanup(t, m, 10, 2)
		deleteGroupCleanup(t, m, 10, 3)
	})

	t.Run("terminal group releases its superseded reference", func(t *testing.T) {
		require.NoError(t, m.AddSegmentChangeGroup(ctx, base))
		ready := base.Clone()
		ready.State = model.SegmentChangeStateReady
		require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready))
		// ABORTED is a terminal state reachable standalone; it releases the
		// superseded reference exactly like COMMITTED (which is composite-only).
		aborted := ready.Clone()
		aborted.State = model.SegmentChangeStateAborted
		require.NoError(t, m.UpdateSegmentChangeGroup(ctx, aborted))

		reuse := base.Clone()
		reuse.GroupID = 2
		reuse.SupersededSegmentIDs = []int64{2001} // parent was released on the terminal transition
		require.NoError(t, m.AddSegmentChangeGroup(ctx, reuse))
		deleteGroupCleanup(t, m, 10, 1)
		deleteGroupCleanup(t, m, 10, 2)
	})
}

// TestMeta_LoadSegmentChangeGroups_ConflictFailClosed verifies recovery rejects
// a persisted superseded-overlap instead of silently picking a winner.
func TestMeta_LoadSegmentChangeGroups_ConflictFailClosed(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	for _, seg := range []*SegmentInfo{
		NewSegmentInfo(&datapb.SegmentInfo{
			NumOfRows: 42,
			ID:        2001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
		}),
	} {
		require.NoError(t, m.AddSegment(ctx, seg))
	}

	g1 := NewTestGroup()
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g1))

	// g2 initially supersedes a DIFFERENT parent so registration succeeds.
	g2 := g1.Clone()
	g2.GroupID = 2
	g2.NewSegmentIDs = []int64{1002}
	g2.SupersededSegmentIDs = []int64{3001}
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g2))

	ready1 := g1.Clone()
	ready1.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready1))
	ready2 := g2.Clone()
	ready2.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready2))

	// Directly overwrite group 2 to also supersede 2001, simulating a stale
	// persisted conflict from an older version.
	forged := ready2.Clone()
	forged.SupersededSegmentIDs = []int64{2001}
	require.NoError(t, m.Catalog.Update(ctx, metastore.SaveSegmentChangeGroup(forged)))

	_, _, _, err = m.loadSegmentChangeGroups(ctx)
	require.Error(t, err, "persisted superseded overlap must fail recovery")
}

// TestMeta_LoadSegmentChangeGroups_MemberConflictFailClosed verifies N2: a
// persisted conflict where two ALIVE groups stage the SAME member must also
// fail recovery (the member-side overlap check, not only the superseded one).
func TestMeta_LoadSegmentChangeGroups_MemberConflictFailClosed(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	g1 := NewTestGroup() // new=[1001]
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g1))

	// g2 stages a DIFFERENT member so registration succeeds.
	g2 := g1.Clone()
	g2.GroupID = 2
	g2.NewSegmentIDs = []int64{1002}
	g2.SupersededSegmentIDs = []int64{3001}
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g2))

	ready1 := g1.Clone()
	ready1.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready1))
	ready2 := g2.Clone()
	ready2.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, ready2))

	// Directly overwrite group 2 to also stage member 1001, simulating a stale
	// persisted conflict from an older version.
	forged := ready2.Clone()
	forged.NewSegmentIDs = []int64{1001}
	require.NoError(t, m.Catalog.Update(ctx, metastore.SaveSegmentChangeGroup(forged)))

	_, _, _, err = m.loadSegmentChangeGroups(ctx)
	require.Error(t, err, "persisted member overlap must fail recovery")
}

type pendingL0Snapshot struct{ CompactionProtection }

func (pendingL0Snapshot) IsCollectionL0CompactionBlocked(int64) bool { return true }

func TestBatchSnapshotGuardsSegmentChangeCommit(t *testing.T) {
	ctx := t.Context()
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	g := NewTestGroup()
	g.Source = model.SegmentChangeSourceForceMerge
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g))
	g = g.Clone()
	g.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, g))
	committed := g.Clone()
	committed.CommitTS = 99
	committed.State = model.SegmentChangeStateCommitted
	m.CompactionProtection = pendingL0Snapshot{}
	err = m.UpdateSegmentsInfoAndChangeGroups(ctx, []metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)})
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(ctx, g.CollectionID, g.GroupID).State)
}

type pausedL0Catalog struct {
	metastore.GenericCatalog
	started chan struct{}
	resume  chan struct{}
}

func (c *pausedL0Catalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	close(c.started)
	<-c.resume
	return c.GenericCatalog.Update(ctx, actions...)
}

func TestBatchSnapshotHandoffOrdersL0CatalogWrite(t *testing.T) {
	ctx := t.Context()
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	seg := BuildSegment(42, 1, 2, "p_42v0")
	require.NoError(t, m.AddSegment(ctx, seg))
	catalog := &pausedL0Catalog{GenericCatalog: m.Catalog, started: make(chan struct{}), resume: make(chan struct{})}
	m.Catalog = catalog
	done := make(chan error, 1)
	go func() {
		done <- m.UpdateSegmentsInfo(ctx, MarkL0Compaction(42), UpdateStatusOperator(2, commonpb.SegmentState_Dropped))
	}()
	select {
	case <-catalog.started:
	case err := <-done:
		t.Fatalf("L0 publication failed before its catalog write: %v", err)
	}
	heldBarrier := !m.snapshotBarrierMu.TryLock()
	if !heldBarrier {
		m.snapshotBarrierMu.Unlock()
	}
	groupFree := m.groupMu.TryLock()
	if groupFree {
		m.groupMu.Unlock()
	}
	close(catalog.resume)
	require.NoError(t, <-done)
	require.True(t, heldBarrier, "durable Pending must wait for an L0 catalog write that already passed its gate")
	require.True(t, groupFree, "L0 catalog write must not hold groupMu")
	unlock := m.LockBatchSnapshotHandoff()
	require.Equal(t, commonpb.SegmentState_Dropped, m.Segments.GetSegment(2).GetState())
	unlock()
}

type blockedCollectionCompaction struct {
	CompactionProtection
	collectionID int64
	segmentID    int64
	l0Blocked    bool
}

func (b blockedCollectionCompaction) IsCollectionCompactionBlocked(id int64) bool {
	return b.collectionID != 0 && id == b.collectionID
}

func (b blockedCollectionCompaction) IsSegmentCompactionProtected(id int64) bool {
	return b.segmentID != 0 && id == b.segmentID
}

func (b blockedCollectionCompaction) IsCollectionL0CompactionBlocked(id int64) bool {
	return b.l0Blocked && b.collectionID != 0 && id == b.collectionID
}

type pausedUpdateCatalog struct {
	metastore.GenericCatalog
	started chan struct{}
	resume  chan struct{}
}

func (c *pausedUpdateCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	close(c.started)
	<-c.resume
	return c.GenericCatalog.Update(ctx, actions...)
}

func TestDirectMixCompactionBlockedAndSerializedWithHandoff(t *testing.T) {
	ctx := t.Context()
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	oldKey := Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue("false")
	defer Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(oldKey)

	input := BuildSegment(42, 1, 10, "p_42v0")
	input.State = commonpb.SegmentState_Flushed
	input.Level = datapb.SegmentLevel_L1
	input.NumOfRows = 100
	require.NoError(t, m.AddSegment(ctx, input))

	task := &datapb.CompactionTask{
		PlanID:        7,
		CollectionID:  42,
		PartitionID:   1,
		Channel:       "p_42v0",
		Type:          datapb.CompactionType_MixCompaction,
		InputSegments: []int64{10},
		Schema:        &schemapb.CollectionSchema{Version: 0},
	}
	result := &datapb.CompactionPlanResult{
		PlanID: 7,
		Segments: []*datapb.CompactionSegment{
			{SegmentID: 20, NumOfRows: 100, Channel: "p_42v0"},
		},
	}

	m.CompactionProtection = blockedCollectionCompaction{collectionID: 42}
	_, err = m.CompleteCompactionMutation(ctx, task, result)
	require.ErrorIs(t, err, merr.ErrCompactionBlocked)
	require.Nil(t, m.Segments.GetSegment(20))
	require.Equal(t, commonpb.SegmentState_Flushed, m.Segments.GetSegment(10).GetState())

	m.CompactionProtection = nil
	catalog := &pausedUpdateCatalog{GenericCatalog: m.Catalog, started: make(chan struct{}), resume: make(chan struct{})}
	m.Catalog = catalog
	done := make(chan error, 1)
	go func() {
		_, err := m.CompleteCompactionMutation(ctx, task, result)
		done <- err
	}()
	select {
	case <-catalog.started:
	case err := <-done:
		t.Fatalf("direct mix compaction failed before catalog update: %v", err)
	}
	heldBarrier := !m.snapshotBarrierMu.TryLock()
	if !heldBarrier {
		m.snapshotBarrierMu.Unlock()
	}
	groupFree := m.groupMu.TryLock()
	if groupFree {
		m.groupMu.Unlock()
	}
	close(catalog.resume)
	require.NoError(t, <-done)
	require.True(t, heldBarrier, "direct mix compaction must hold snapshotBarrierMu.RLock through catalog write and publish")
	require.True(t, groupFree, "direct mix compaction must not hold groupMu across catalog write")
	require.NotNil(t, m.Segments.GetSegment(20))
	require.Equal(t, commonpb.SegmentState_Dropped, m.Segments.GetSegment(10).GetState())
}

func TestBatchSnapshotGuardsExternalRefresh(t *testing.T) {
	ctx := t.Context()
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)

	// Path 1: SegmentChangeGroup with ExternalRefresh source must be blocked.
	g := NewTestGroup()
	g.Source = model.SegmentChangeSourceExternalRefresh
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g))
	g = g.Clone()
	g.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, g))
	committed := g.Clone()
	committed.CommitTS = 99
	committed.State = model.SegmentChangeStateCommitted
	m.CompactionProtection = blockedCollectionCompaction{collectionID: g.CollectionID, l0Blocked: true}
	err = m.UpdateSegmentsInfoAndChangeGroups(ctx, []metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)})
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(ctx, g.CollectionID, g.GroupID).State)

	// Path 2: direct UpdateSegmentsInfo with MarkExternalRefresh / MarkSnapshotMaterializationBarrier
	// must be blocked while materialization is active.
	seg := BuildSegment(g.CollectionID, 1, 200, "p_ext")
	seg.State = commonpb.SegmentState_Flushed
	require.NoError(t, m.AddSegment(ctx, seg))
	err = m.UpdateSegmentsInfo(ctx, MarkExternalRefresh(g.CollectionID), UpdateStatusOperator(200, commonpb.SegmentState_Dropped))
	require.ErrorIs(t, err, merr.ErrCompactionBlocked)
	require.Equal(t, commonpb.SegmentState_Flushed, m.Segments.GetSegment(200).GetState())

	// Path 3: startup recovery of an empty-output READY ExternalRefresh group
	// with live parents must defer publication while materialization barrier is active.
	emptyGroup := NewTestGroup()
	emptyGroup.GroupID = 9901
	emptyGroup.CollectionID = g.CollectionID
	emptyGroup.Source = model.SegmentChangeSourceExternalRefresh
	emptyGroup.NewSegmentIDs = nil
	emptyGroup.SupersededSegmentIDs = []int64{200}
	require.NoError(t, m.AddSegmentChangeGroup(ctx, emptyGroup))
	emptyGroup = emptyGroup.Clone()
	emptyGroup.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, emptyGroup))
	require.NoError(t, m.reconcileAliveSegmentChangeGroup(ctx, emptyGroup, nil))
	require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(ctx, g.CollectionID, 9901).State, "empty-output ExternalRefresh recovery must defer under active snapshot barrier")
	require.Equal(t, commonpb.SegmentState_Flushed, m.Segments.GetSegment(200).GetState(), "superseded parent must stay Flushed while snapshot barrier is active")

	// Path 4: post-commit snapshot compaction protection TTL (l0Blocked=false)
	// must NOT block backfill or external-refresh publication.
	m.CompactionProtection = blockedCollectionCompaction{collectionID: g.CollectionID, segmentID: 200, l0Blocked: false}
	require.NoError(t, m.UpdateSegmentsInfo(ctx, MarkSnapshotMaterializationBarrier(g.CollectionID), UpdateStatusOperator(200, commonpb.SegmentState_Dropped)))
	require.Equal(t, commonpb.SegmentState_Dropped, m.Segments.GetSegment(200).GetState())
}

func TestSnapshotCandidateSegmentsExcludesInvisibleCompactionOutputs(t *testing.T) {
	ctx := t.Context()
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)

	// Input segment (visible), unpublished clustering output (invisible+compaction),
	// and normal unsorted flushed segment (invisible, not compaction).
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 100, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
	})))
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 200, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
		IsInvisible: true, CreatedByCompaction: true,
	})))
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 300, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
		IsInvisible: true, CreatedByCompaction: false,
	})))

	candidates := m.SnapshotCandidateSegments(10)
	got := make([]int64, 0, len(candidates))
	for _, s := range candidates {
		got = append(got, s.GetID())
	}
	require.ElementsMatch(t, []int64{100, 300}, got, "invisible compaction output must be excluded while normal flush segments stay included")
}

func TestCollectionToGroupsIndexScopesExclusions(t *testing.T) {
	ctx := t.Context()
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)

	g1 := NewTestGroup()
	g1.GroupID = 101
	g1.CollectionID = 10
	g1.NewSegmentIDs = []int64{1001}
	g1.SupersededSegmentIDs = []int64{1002}
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g1))

	g2 := NewTestGroup()
	g2.GroupID = 201
	g2.CollectionID = 20
	g2.NewSegmentIDs = []int64{2001}
	g2.SupersededSegmentIDs = []int64{2002}
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g2))

	ex10 := m.SegmentChangeCompactionExclusions(10)
	require.True(t, ex10.Contain(1001))
	require.True(t, ex10.Contain(1002))
	require.False(t, ex10.Contain(2001))

	aborted := g1.Clone()
	aborted.State = model.SegmentChangeStateAborted
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, aborted))
	require.NoError(t, m.DeleteSegmentChangeGroup(ctx, 10, 101))
	require.Empty(t, m.SegmentChangeCompactionExclusions(10).Collect())
	require.True(t, m.SegmentChangeCompactionExclusions(20).Contain(2001))

	require.NoError(t, m.DropSegmentChangeGroupsOfCollection(ctx, 20))
	require.NotContains(t, m.collectionToGroups, int64(20), "DropSegmentChangeGroupsOfCollection must clear collectionToGroups")
}

func TestPublishClusteringSegmentsSerializesWithHandoff(t *testing.T) {
	ctx := t.Context()
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 100, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
	})))
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 200, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed, IsInvisible: true,
	})))

	// When blocked, onVisible must not execute and no segments may change state.
	m.CompactionProtection = blockedCollectionCompaction{collectionID: 10}
	called := false
	err = m.PublishClusteringSegments(ctx, 10, 99, []int64{100}, []int64{200}, func() error {
		called = true
		return nil
	})
	require.ErrorIs(t, err, merr.ErrCompactionBlocked)
	require.False(t, called)
	require.True(t, m.Segments.GetSegment(200).GetIsInvisible())
	require.Equal(t, commonpb.SegmentState_Flushed, m.Segments.GetSegment(100).GetState())

	// When not blocked, PublishClusteringSegments holds snapshotBarrierMu.RLock()
	// across the visibility flip and retires input segments atomically against handoff.
	m.CompactionProtection = nil
	heldLock := false
	err = m.PublishClusteringSegments(ctx, 10, 99, []int64{100}, []int64{200}, func() error {
		heldLock = !m.snapshotBarrierMu.TryLock()
		if !heldLock {
			m.snapshotBarrierMu.Unlock()
		}
		require.False(t, m.Segments.GetSegment(200).GetIsInvisible())
		require.Equal(t, int64(99), m.Segments.GetSegment(200).GetPartitionStatsVersion())
		require.Equal(t, commonpb.SegmentState_Dropped, m.Segments.GetSegment(100).GetState(), "input segments must already be retired before onVisible")
		return nil
	})
	require.NoError(t, err)
	require.True(t, heldLock, "PublishClusteringSegments must hold snapshotBarrierMu.RLock across onVisible")
	require.Equal(t, commonpb.SegmentState_Dropped, m.Segments.GetSegment(100).GetState())
}

func TestPublishClusteringSegments_RetiredPlan(t *testing.T) {
	ctx := t.Context()
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	for _, seg := range []*datapb.SegmentInfo{
		{ID: 100, State: commonpb.SegmentState_Dropped},
		{ID: 101, State: commonpb.SegmentState_Flushed},
		{ID: 102, State: commonpb.SegmentState_Flushed},
		{ID: 200, State: commonpb.SegmentState_Flushed, IsInvisible: true},
		{ID: 201, State: commonpb.SegmentState_Dropped, PartitionStatsVersion: 99},
		{ID: 202, State: commonpb.SegmentState_Flushed, PartitionStatsVersion: 98},
		{ID: 203, State: commonpb.SegmentState_Flushed, PartitionStatsVersion: 99},
	} {
		seg.CollectionID, seg.PartitionID = 10, 1
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(seg)))
	}
	require.ErrorIs(t, m.ValidateSegmentStateBeforeCompleteCompactionMutation(&datapb.CompactionTask{
		PlanID: 99, CollectionID: 10, Type: datapb.CompactionType_ClusteringCompaction,
		InputSegments: []int64{100}, ResultSegments: []int64{202},
	}), merr.ErrSegmentNotFound)
	m.CompactionProtection = blockedCollectionCompaction{collectionID: 10}
	started, err := m.HasClusteringPublicationStarted(ctx, 10, 99, []int64{100}, []int64{200, 201, 202})
	require.NoError(t, err)
	require.False(t, started)
	for _, tc := range []struct {
		name    string
		inputs  []int64
		results []int64
	}{
		{"retired input", []int64{100, 101}, []int64{200}},
		{"no outputs and retired input", []int64{100}, nil},
		{"different plan", []int64{100}, []int64{202}},
		{"retired output", []int64{101}, []int64{200, 201}},
		{"missing output", []int64{101}, []int64{200, 204}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := m.PublishClusteringSegments(ctx, 10, 99, tc.inputs, tc.results, func() error {
				t.Fatal("obsolete plan must not publish partition stats")
				return nil
			})
			require.ErrorIs(t, err, merr.ErrSegmentNotFound)
			require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 101).GetState())
			require.True(t, m.GetSegment(ctx, 200).GetIsInvisible())
		})
	}
	// Sorting may legitimately leave no rows to publish. A live plan must
	// still wait for the snapshot barrier before retiring its inputs.
	require.ErrorIs(t, m.PublishClusteringSegments(ctx, 10, 99, []int64{101}, nil, nil), merr.ErrCompactionBlocked)
	// Once a sibling has become visible, finish the transition even if the
	// obsolete result appears first. Stats must never name the lost member.
	err = m.PublishClusteringSegments(ctx, 10, 99, []int64{102}, []int64{201, 203, 200}, func() error {
		t.Fatal("partially retired generation published partition stats")
		return nil
	})
	require.ErrorIs(t, err, merr.ErrSegmentNotFound)
	require.False(t, IsClusteringPublishUncertain(err))
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 102).GetState())
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 201).GetState())
	require.False(t, m.GetSegment(ctx, 200).GetIsInvisible())
	m.CompactionProtection = nil
	require.NoError(t, m.PublishClusteringSegments(ctx, 10, 99, []int64{101}, nil, nil))
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 101).GetState())
}

func TestHasClusteringPublicationStarted_DurableOutput(t *testing.T) {
	ctx := t.Context()
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	result := &datapb.SegmentInfo{
		ID: 200, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed, IsInvisible: true,
	}
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(result)))
	// A lost response can leave memory at the unpublished revision.
	persisted := m.GetSegment(ctx, 200).Clone()
	persisted.IsInvisible = false
	persisted.PartitionStatsVersion = 99
	for _, state := range []commonpb.SegmentState{commonpb.SegmentState_Flushed, commonpb.SegmentState_Dropped} {
		persisted.State = state
		require.NoError(t, metastore.AlterSegments(ctx, m.Catalog, []*datapb.SegmentInfo{persisted.SegmentInfo}))
		started, err := m.HasClusteringPublicationStarted(ctx, 10, 99, nil, []int64{200})
		require.NoError(t, err)
		require.Equal(t, state == commonpb.SegmentState_Flushed, started)
	}
}

func TestPublishClusteringSegments_EmptyResultRetry(t *testing.T) {
	ctx := t.Context()
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	inputs := []int64{100, 101}
	for _, id := range inputs {
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, State: commonpb.SegmentState_Flushed, CollectionID: 10, PartitionID: 1, PartitionStatsVersion: 98,
		})))
	}
	// The first chunk commits, but a response for the full write is lost.
	var alter func(context.Context, metastore.GenericCatalog, []*datapb.SegmentInfo, ...metastore.BinlogsIncrement) error
	patch := mockey.Mock(metastore.AlterSegments).Origin(&alter).To(
		func(ctx context.Context, catalog metastore.GenericCatalog, segments []*datapb.SegmentInfo, increments ...metastore.BinlogsIncrement) error {
			require.NoError(t, alter(ctx, catalog, segments[:1], increments...))
			return merr.WrapErrIoFailedReason("second chunk failed")
		}).Build()
	err = m.PublishClusteringSegments(ctx, 10, 99, inputs, nil, nil)
	patch.UnPatch()
	require.True(t, IsClusteringPublishUncertain(err))
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 100).GetState())
	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 101).GetState())
	started, err := m.HasClusteringPublicationStarted(ctx, 10, 99, inputs, nil)
	require.NoError(t, err)
	require.True(t, started)
	started, err = m.HasClusteringPublicationStarted(ctx, 10, 98, inputs, nil)
	require.NoError(t, err)
	require.False(t, started)
	require.ErrorIs(t, m.PublishClusteringSegments(ctx, 10, 98, inputs, nil, nil), merr.ErrSegmentNotFound)

	// The plan may finish behind a later barrier. A failed stats write
	// must remain retryable even after the last input has been retired.
	m.CompactionProtection = blockedCollectionCompaction{collectionID: 10}
	err = m.PublishClusteringSegments(ctx, 10, 99, inputs, nil, func() error {
		return merr.WrapErrIoFailedReason("stats write failed")
	})
	require.True(t, IsClusteringPublishUncertain(err))
	called := false
	require.NoError(t, m.PublishClusteringSegments(ctx, 10, 99, inputs, nil, func() error {
		called = true
		return nil
	}))
	require.True(t, called)
	for _, id := range inputs {
		input := m.GetSegment(ctx, id)
		require.True(t, retiredByEmptyClustering(input.SegmentInfo, 99))
		require.Equal(t, int64(98), input.GetLastPartitionStatsVersion())
	}
}

func TestPublishClusteringSegmentsPartialRecoveryResumesRetirement(t *testing.T) {
	ctx := t.Context()
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	// Simulate crash mid-chunked retirement: result 200 is already visible,
	// input 100 was already dropped, and input 101 is still Flushed.
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 100, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Dropped,
	})))
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 101, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
	})))
	require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID: 200, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed, IsInvisible: false, PartitionStatsVersion: 99,
	})))

	taskProto := &datapb.CompactionTask{
		PlanID:         99,
		CollectionID:   10,
		PartitionID:    1,
		Type:           datapb.CompactionType_ClusteringCompaction,
		State:          datapb.CompactionTaskState_indexing,
		InputSegments:  []int64{100, 101},
		ResultSegments: []int64{200},
	}
	// Recovery validation must NOT treat already-dropped input 100 as ErrSegmentNotFound
	// when result segment 200 is already visible.
	require.NoError(t, m.ValidateSegmentStateBeforeCompleteCompactionMutation(taskProto))

	// Even with a later snapshot barrier installed, resuming PublishClusteringSegments
	// must finish retiring remaining input 101 instead of leaving dual generations.
	m.CompactionProtection = blockedCollectionCompaction{collectionID: 10}
	require.NoError(t, m.PublishClusteringSegments(ctx, 10, 99, []int64{100, 101}, []int64{200}, nil))
	require.Equal(t, commonpb.SegmentState_Dropped, m.Segments.GetSegment(101).GetState())
}

func TestApplySegmentChangesPreservesErrCompactionBlocked(t *testing.T) {
	ctx := t.Context()
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)

	g := NewTestGroup()
	g.Source = model.SegmentChangeSourceMixCompaction
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g))
	g = g.Clone()
	g.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, g))
	committed := g.Clone()
	committed.CommitTS = 99
	committed.State = model.SegmentChangeStateCommitted

	m.CompactionProtection = blockedCollectionCompaction{collectionID: g.CollectionID}
	err = m.UpdateSegmentsInfoAndChangeGroups(ctx, []metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)})
	require.ErrorIs(t, err, merr.ErrCompactionBlocked)
}

func TestPublishClusteringSegments_SnapshotBetweenAttempts(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed int
		failRead  bool
	}{
		{"partial outputs", 1, false},
		{"partial retirements", 3, false},
		{"lost write and read responses", 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			m, err := NewMemoryMeta(t)
			require.NoError(t, err)
			inputs, outputs := []int64{100, 101}, []int64{200, 201}
			for _, id := range []int64{100, 101, 200, 201} {
				require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
					ID: id, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
					CreatedByCompaction: id >= 200, IsInvisible: id >= 200,
				})))
			}
			candidates := func() []int64 {
				var ids []int64
				for _, s := range m.SnapshotCandidateSegments(10) {
					ids = append(ids, s.GetID())
				}
				return ids
			}
			var alter func(context.Context, metastore.GenericCatalog, []*datapb.SegmentInfo, ...metastore.BinlogsIncrement) error
			write := mockey.Mock(metastore.AlterSegments).Origin(&alter).To(
				func(ctx context.Context, cat metastore.GenericCatalog, segs []*datapb.SegmentInfo, increments ...metastore.BinlogsIncrement) error {
					require.NoError(t, alter(ctx, cat, segs[:tc.committed], increments...))
					return merr.WrapErrIoFailedReason("lost response")
				}).Build()
			func() {
				defer write.UnPatch()
				if tc.failRead {
					read := mockey.Mock(metastore.ListValues[*datapb.SegmentInfo]).Return(nil, merr.ErrServiceUnavailable).Build()
					defer read.UnPatch()
				}
				err = m.PublishClusteringSegments(ctx, 10, 99, inputs, outputs, nil)
			}()
			require.True(t, IsClusteringPublishUncertain(err))
			require.ElementsMatch(t, inputs, candidates())

			m.CompactionProtection = blockedCollectionCompaction{segmentID: 101}
			if tc.failRead {
				read := mockey.Mock(mockey.GetMethod(m.Catalog, "Get")).Return(nil, metastore.Revision(0), merr.ErrServiceUnavailable).Build()
				err = m.PublishClusteringSegments(ctx, 10, 99, inputs, outputs, nil)
				read.UnPatch()
				require.True(t, IsClusteringPublishUncertain(err))
				require.ErrorIs(t, err, merr.ErrServiceUnavailable)
				require.ElementsMatch(t, inputs, candidates())
			}
			require.NoError(t, m.PublishClusteringSegments(ctx, 10, 99, inputs, outputs, nil))
			require.ElementsMatch(t, outputs, candidates())
		})
	}
}

func TestPublishClusteringSegmentsPartialOutputChunksAndErrorClassification(t *testing.T) {
	t.Run("crash between output chunks resumes under snapshot barrier without dual generations", func(t *testing.T) {
		ctx := t.Context()
		m, err := NewMemoryMeta(t)
		require.NoError(t, err)
		// Simulate crash between output chunks: output 200 is already visible,
		// output 201 is still invisible, and inputs 100 & 101 are still Flushed.
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: 100, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
		})))
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: 101, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
		})))
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: 200, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
			CreatedByCompaction: true, IsInvisible: false, PartitionStatsVersion: 99,
		})))
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: 201, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
			CreatedByCompaction: true, IsInvisible: true,
		})))

		// Even with an active batch snapshot barrier, partial publication must finish
		// flipping output 201 visible and dropping inputs 100 & 101.
		m.CompactionProtection = blockedCollectionCompaction{collectionID: 10}
		require.NoError(t, m.PublishClusteringSegments(ctx, 10, 99, []int64{100, 101}, []int64{200, 201}, nil))

		candidates := m.SnapshotCandidateSegments(10)
		gotIDs := make([]int64, 0, len(candidates))
		for _, seg := range candidates {
			gotIDs = append(gotIDs, seg.GetID())
		}
		require.ElementsMatch(t, []int64{200, 201}, gotIDs, "snapshot candidates must contain only the complete output generation")
		require.Equal(t, commonpb.SegmentState_Dropped, m.Segments.GetSegment(100).GetState())
		require.Equal(t, commonpb.SegmentState_Dropped, m.Segments.GetSegment(101).GetState())
	})

	t.Run("preserves permanent and transient catalog error classification", func(t *testing.T) {
		ctx := t.Context()
		m, err := NewMemoryMeta(t)
		require.NoError(t, err)
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: 100, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
		})))
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: 200, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed,
			CreatedByCompaction: true, IsInvisible: true,
		})))

		permErr := merr.WrapErrDataIntegrityMsg("corrupt segment metadata")
		permPatch := mockey.Mock(metastore.AlterSegments).Return(permErr).Build()
		err = m.PublishClusteringSegments(ctx, 10, 99, []int64{100}, []int64{200}, nil)
		permPatch.UnPatch()
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.False(t, merr.IsRetryableErr(err), "permanent catalog error must remain non-retryable")
		require.Contains(t, err.Error(), "publishClusteringSegments AlterSegments")

		transientErr := merr.WrapErrServiceUnavailableMsg("etcd unavailable")
		transientPatch := mockey.Mock(metastore.AlterSegments).Return(transientErr).Build()
		err = m.PublishClusteringSegments(ctx, 10, 99, []int64{100}, []int64{200}, nil)
		transientPatch.UnPatch()
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.True(t, merr.IsRetryableErr(err), "transient catalog error must remain retryable")
		require.False(t, IsClusteringPublishUncertain(err), "untouched catalog write must not be marked uncertain")
	})

	t.Run("marks uncertain on partial write, failed reconciliation, or onVisible error", func(t *testing.T) {
		ctx := t.Context()
		m, err := NewMemoryMeta(t)
		require.NoError(t, err)
		for _, seg := range []*datapb.SegmentInfo{
			{ID: 100, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed},
			{ID: 101, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed},
			{ID: 200, CollectionID: 10, PartitionID: 1, State: commonpb.SegmentState_Flushed, CreatedByCompaction: true, IsInvisible: true},
		} {
			require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(seg)))
		}

		// Case 1: reconciliation fails after AlterSegments error -> uncertain.
		alterPatch := mockey.Mock(metastore.AlterSegments).Return(merr.WrapErrIoFailedReason("write err")).Build()
		listPatch := mockey.Mock(metastore.ListValues[*datapb.SegmentInfo]).Return(nil, merr.ErrServiceUnavailable).Build()
		err = m.PublishClusteringSegments(ctx, 10, 99, []int64{100, 101}, []int64{200}, nil)
		listPatch.UnPatch()
		alterPatch.UnPatch()
		require.True(t, IsClusteringPublishUncertain(err))

		// Case 2: output 200 is visible before the second input retirement fails.
		var origAlter func(context.Context, metastore.GenericCatalog, []*datapb.SegmentInfo, ...metastore.BinlogsIncrement) error
		partialPatch := mockey.Mock(metastore.AlterSegments).Origin(&origAlter).To(
			func(callCtx context.Context, cat metastore.GenericCatalog, segs []*datapb.SegmentInfo, binlogs ...metastore.BinlogsIncrement) error {
				require.NoError(t, origAlter(callCtx, cat, segs[:2], binlogs...))
				return merr.WrapErrIoFailedReason("chunk 2 failed")
			}).Build()
		err = m.PublishClusteringSegments(ctx, 10, 99, []int64{100, 101}, []int64{200}, nil)
		partialPatch.UnPatch()
		require.True(t, IsClusteringPublishUncertain(err))
		started, checkErr := m.HasClusteringPublicationStarted(ctx, 10, 99, []int64{100, 101}, []int64{200})
		require.NoError(t, checkErr)
		require.True(t, started)

		// Case 3: retry converges remaining segment; failing onVisible must still be marked uncertain.
		err = m.PublishClusteringSegments(ctx, 10, 99, []int64{100, 101}, []int64{200}, func() error {
			return merr.WrapErrIoFailedReason("partition stats write failed")
		})
		require.True(t, IsClusteringPublishUncertain(err))
	})
}
