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

package clusterutil

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func testSnapshot() *clusteringpb.ClusterStatsSnapshot {
	return &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  1,
		Scope:          &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "channel", FieldId: 100},
		Version:        3,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_FloatVector,
		Groups: []*clusteringpb.GroupState{
			{GroupId: 7, GroupTotalRows: 20, TotalCentroids: 2, CrossGroupRatio: 0.05, CrossClusterRatio: 0.10},
			{GroupId: 8, GroupTotalRows: 10, TotalCentroids: 1},
		},
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        "L2",
				Dim:               4,
				NumCentroids:      3,
				CentroidsFile:     "files/cluster_snapshot/1/2/channel/100/1/3-att1/centroids.parquet",
				CentroidsFileSize: 512,
				HeadIndexFiles:    []string{"files/cluster_snapshot/1/2/channel/100/1/3-att1/head/index"},
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "HNSW", "metric_type": "L2"},
			},
		},
	}
}

func testTopology() *VectorTopology {
	return &VectorTopology{
		GroupIDs:        []int64{7, 7, 8},
		ClusterIDs:      []int32{1, 2, 1},
		DisableVersions: []int32{0, 0, 0},
	}
}

func TestSnapshotStableIDRoundTrip(t *testing.T) {
	source := testSnapshot()
	topo := testTopology()
	snapshot, err := NewSnapshotWithTopology(source, topo)
	require.NoError(t, err)
	topo.ClusterIDs[0] = 77
	topo.GroupIDs[0] = 90
	cid, group, found := snapshot.ClusterIdentity(0)
	require.True(t, found)
	require.Equal(t, int32(1), cid)
	require.Equal(t, int64(7), group)

	bytes, err := snapshot.MarshalBinary()
	require.NoError(t, err)
	restoredMeta, err := UnmarshalSnapshot(bytes)
	require.NoError(t, err)
	require.True(t, proto.Equal(snapshot.Metadata(), restoredMeta.Metadata()))

	restored, err := NewSnapshotWithTopology(restoredMeta.Metadata(), testTopology())
	require.NoError(t, err)
	g7, ok := restored.GroupOffsetIndex(7)
	require.True(t, ok)
	off, ok := g7.HeadOffset(2)
	require.True(t, ok)
	require.Equal(t, 1, off)
	_, ok = g7.HeadOffset(3)
	require.False(t, ok)

	ref := &clusteringpb.ClusterSnapshotRef{Scope: testSnapshot().Scope, Version: 3, Path: "files/cluster_snapshot/1/2/channel/100/1/3-att1/snapshot"}
	require.NoError(t, ValidateSnapshotBinding(restored.Metadata(), ref))
	ref.Scope.PartitionId++
	require.ErrorIs(t, ValidateSnapshotBinding(restored.Metadata(), ref), merr.ErrServiceInternal)
}

func TestSnapshotMalformedPersistedState(t *testing.T) {
	for name, mutate := range map[string]func(*clusteringpb.ClusterStatsSnapshot){
		"missing scope":        func(s *clusteringpb.ClusterStatsSnapshot) { s.Scope = nil },
		"zero analyze_version": func(s *clusteringpb.ClusterStatsSnapshot) { s.AnalyzeVersion = 0 },
		"missing head":         func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().HeadIndexFiles = nil },
		"zero centroids":       func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().NumCentroids = 0 },
		"mismatched sum":       func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().NumCentroids = 99 },
		"missing groups":       func(s *clusteringpb.ClusterStatsSnapshot) { s.Groups = nil },
		"unsorted groups":      func(s *clusteringpb.ClusterStatsSnapshot) { s.Groups[0].GroupId = 9 },
		"unknown format":       func(s *clusteringpb.ClusterStatsSnapshot) { s.FormatVersion++ },
		"missing spec":         func(s *clusteringpb.ClusterStatsSnapshot) { s.Spec = nil },
		"all draining": func(s *clusteringpb.ClusterStatsSnapshot) {
			s.Groups[0].DisableVersion = 3
			s.Groups[0].CrossGroupRatio = 1
			s.Groups[0].CrossClusterRatio = 1
			s.Groups[1].DisableVersion = 3
			s.Groups[1].CrossGroupRatio = 1
			s.Groups[1].CrossClusterRatio = 1
		},
		"0-row draining ratio != 1": func(s *clusteringpb.ClusterStatsSnapshot) {
			s.Groups[0].DisableVersion = 3
			s.Groups[0].GroupTotalRows = 0
			s.Groups[0].CrossGroupRatio = 0
			s.Groups[0].CrossClusterRatio = 0
		},
		"bad ratio order": func(s *clusteringpb.ClusterStatsSnapshot) {
			s.Groups[0].CrossGroupRatio = 0.5
			s.Groups[0].CrossClusterRatio = 0.2
		},
		"orphan lineage":     func(s *clusteringpb.ClusterStatsSnapshot) { s.Groups[1].FromGroupIds = []int64{7} },
		"bad disabled count": func(s *clusteringpb.ClusterStatsSnapshot) { s.Groups[0].DisabledCentroids = s.Groups[0].TotalCentroids },
	} {
		t.Run(name, func(t *testing.T) {
			source := testSnapshot()
			mutate(source)
			require.ErrorIs(t, ValidateSnapshot(source), merr.ErrServiceInternal)
			data, err := proto.Marshal(source)
			require.NoError(t, err)
			_, err = UnmarshalSnapshot(data)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		})
	}

	// Non-nullable COSINE WITHOUT is_null_group MUST succeed!
	cosNonNull := testSnapshot()
	cosNonNull.GetVector().MetricType = "COSINE"
	cosNonNull.GetVector().HeadIndexParams["metric_type"] = "COSINE"
	require.NoError(t, ValidateSnapshot(cosNonNull))

	// 384 active + 16 draining = 400 total groups succeeds; 385 active or 401 total fails.
	atCap := testSnapshot()
	atCap.Groups = make([]*clusteringpb.GroupState, 400)
	for i := range atCap.Groups {
		if i < 384 {
			atCap.Groups[i] = &clusteringpb.GroupState{GroupId: int64(i + 1), TotalCentroids: 1}
		} else {
			atCap.Groups[i] = &clusteringpb.GroupState{GroupId: int64(i + 1), DisableVersion: 2, TotalCentroids: 1, DisabledCentroids: 1, CrossGroupRatio: 1.0, CrossClusterRatio: 1.0}
		}
	}
	atCap.GetVector().NumCentroids = 400
	require.NoError(t, ValidateSnapshot(atCap))

	overActive := proto.Clone(atCap).(*clusteringpb.ClusterStatsSnapshot)
	overActive.Groups[384].DisableVersion = 0
	overActive.Groups[384].DisabledCentroids = 0
	overActive.Groups[384].CrossGroupRatio = 0
	overActive.Groups[384].CrossClusterRatio = 0
	require.ErrorIs(t, ValidateSnapshot(overActive), merr.ErrServiceInternal)

	overTotal := proto.Clone(atCap).(*clusteringpb.ClusterStatsSnapshot)
	overTotal.Groups = append(overTotal.Groups, &clusteringpb.GroupState{GroupId: 401, DisableVersion: 2, TotalCentroids: 1, DisabledCentroids: 1, CrossGroupRatio: 1.0, CrossClusterRatio: 1.0})
	overTotal.GetVector().NumCentroids = 401
	require.ErrorIs(t, ValidateSnapshot(overTotal), merr.ErrServiceInternal)
}

func TestSnapshotPureNullSpecialGroupAndSelfContainedSuccessor(t *testing.T) {
	nullVecSnap := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  1,
		Scope:          &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100},
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_FloatVector,
		Groups: []*clusteringpb.GroupState{
			{GroupId: 100, IsNullGroup: true, GroupTotalRows: 5},
			{GroupId: 101, GroupTotalRows: 50, TotalCentroids: 2},
		},
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        "COSINE",
				Dim:               4,
				NumCentroids:      2,
				CentroidsFile:     "files/cluster_snapshot/1/2/ch/100/1/1-att1/centroids.parquet",
				CentroidsFileSize: 256,
				HeadIndexFiles:    []string{"files/cluster_snapshot/1/2/ch/100/1/1-att1/head/index"},
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "HNSW", "metric_type": "COSINE"},
			},
		},
	}
	ref1 := &clusteringpb.ClusterSnapshotRef{Scope: nullVecSnap.Scope, Version: 1, Path: "files/cluster_snapshot/1/2/ch/100/1/1-att1/snapshot"}
	require.NoError(t, ValidatePublicationArtifacts(nullVecSnap, nil, ref1, "files"))
	require.Equal(t, int64(100), FindUniqueNullGroupID(nullVecSnap))
	require.Equal(t, 1, NormalWritableGroupCount(nullVecSnap))

	// Impure IsNullGroup (carrying centroids or disable_version > 0) MUST be rejected!
	impureNull := proto.Clone(nullVecSnap).(*clusteringpb.ClusterStatsSnapshot)
	impureNull.Groups[0].TotalCentroids = 1
	require.Error(t, ValidateSnapshot(impureNull))

	base, err := NewSnapshot(nullVecSnap)
	require.NoError(t, err)

	v2 := proto.Clone(nullVecSnap).(*clusteringpb.ClusterStatsSnapshot)
	v2.Version = 2
	v2.GetVector().CentroidsFile = "files/cluster_snapshot/1/2/ch/100/1/2-att2/centroids.parquet"
	v2.GetVector().HeadIndexFiles = []string{"files/cluster_snapshot/1/2/ch/100/1/2-att2/head/index"}
	ref2 := &clusteringpb.ClusterSnapshotRef{Scope: nullVecSnap.Scope, Version: 2, Path: "files/cluster_snapshot/1/2/ch/100/1/2-att2/snapshot"}
	require.NoError(t, base.ValidateSuccessor(v2))
	require.NoError(t, ValidatePublicationArtifacts(v2, nullVecSnap, ref2, "files"))

	// Reusing head/* or centroids.parquet across versions must fail.
	reusedHead := proto.Clone(v2).(*clusteringpb.ClusterStatsSnapshot)
	reusedHead.GetVector().HeadIndexFiles = nullVecSnap.GetVector().GetHeadIndexFiles()
	require.Error(t, base.ValidateSuccessor(reusedHead))
	require.Error(t, ValidatePublicationArtifacts(reusedHead, nullVecSnap, ref2, "files"))

	reusedCentroids := proto.Clone(v2).(*clusteringpb.ClusterStatsSnapshot)
	reusedCentroids.GetVector().CentroidsFile = nullVecSnap.GetVector().GetCentroidsFile()
	require.Error(t, base.ValidateSuccessor(reusedCentroids))
	require.Error(t, ValidatePublicationArtifacts(reusedCentroids, nullVecSnap, ref2, "files"))
}

func TestSingleFileMCLVContract(t *testing.T) {
	single := []*datapb.FieldBinlog{{
		FieldID: 100,
		Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: "mclv.parquet", EntriesNum: 10}},
	}}
	require.NoError(t, ValidateVectorClusterLogs(100, single, 10))
	require.NoError(t, ValidateVectorRowStatsChunks([]string{"mclv.parquet"}, []int64{10}, 10))

	multi := []*datapb.FieldBinlog{{
		FieldID: 100,
		Binlogs: []*datapb.Binlog{
			{LogID: 1, LogPath: "first.parquet", EntriesNum: 5},
			{LogID: 2, LogPath: "second.parquet", EntriesNum: 5},
		},
	}}
	require.Error(t, ValidateVectorClusterLogs(100, multi, 10))
	require.Error(t, ValidateVectorRowStatsChunks([]string{"a", "b"}, []int64{5, 5}, 10))

	_, err := NewSnapshotWithTopology(testSnapshot(), &VectorTopology{
		GroupIDs:   []int64{7, 7, 8},
		ClusterIDs: []int32{math.MaxInt32, 2, 1},
	})
	require.Error(t, err)
}

func TestPublicationRejectsEmptyAttemptID(t *testing.T) {
	bareSnap := testSnapshot()
	bareSnap.GetVector().CentroidsFile = "files/cluster_snapshot/1/2/channel/100/1/3/centroids.parquet"
	bareSnap.GetVector().HeadIndexFiles = []string{"files/cluster_snapshot/1/2/channel/100/1/3/head/index"}
	bareRef := &clusteringpb.ClusterSnapshotRef{
		Scope:   bareSnap.Scope,
		Version: 3,
		Path:    "files/cluster_snapshot/1/2/channel/100/1/3/snapshot",
	}
	require.ErrorIs(t, ValidatePublicationArtifacts(bareSnap, nil, bareRef, "files"), merr.ErrDataIntegrity)
}

func TestTopologyOwnershipImmutabilityAndValidation(t *testing.T) {
	source := testSnapshot()
	snap, err := NewSnapshotWithTopology(source, testTopology())
	require.NoError(t, err)

	// Mutating Topology() return value must not corrupt pinned snapshot state.
	gotTopo := snap.Topology()
	require.NotNil(t, gotTopo)
	gotTopo.ClusterIDs[0] = 999
	gotTopo.GroupIDs[0] = 888
	gotTopo.DisableVersions[0] = 3
	cid, gid, ok := snap.ClusterIdentity(0)
	require.True(t, ok)
	require.Equal(t, int32(1), cid)
	require.Equal(t, int64(7), gid)
	require.Equal(t, int32(0), snap.Topology().DisableVersions[0])

	// Reject unknown group_id in topology.
	badGroup := testTopology()
	badGroup.GroupIDs[2] = 999
	_, err = NewSnapshotWithTopology(testSnapshot(), badGroup)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// Reject mismatched per-group centroid counts.
	badCount := testTopology()
	badCount.GroupIDs = []int64{7, 8, 8}
	badCount.ClusterIDs = []int32{1, 1, 2}
	_, err = NewSnapshotWithTopology(testSnapshot(), badCount)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// Reject negative or future disable_version in topology.
	negDis := testTopology()
	negDis.DisableVersions[0] = -1
	_, err = NewSnapshotWithTopology(testSnapshot(), negDis)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	futureDis := testTopology()
	futureDis.DisableVersions[0] = 99
	_, err = NewSnapshotWithTopology(testSnapshot(), futureDis)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// Reject slot assigned to pure-NULL is_null_group.
	specialSnap := testSnapshot()
	specialSnap.Groups = append([]*clusteringpb.GroupState{
		{GroupId: 1, IsNullGroup: true},
	}, specialSnap.Groups...)
	specialTopo := testTopology()
	specialTopo.GroupIDs = []int64{1, 7, 8}
	specialTopo.ClusterIDs = []int32{1, 1, 1}
	_, err = NewSnapshotWithTopology(specialSnap, specialTopo)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// Reject non-nil topology on Scalar snapshot.
	scalarSnap := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  1,
		Scope:          testSnapshot().Scope,
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Int64,
		Groups: []*clusteringpb.GroupState{
			{GroupId: 10, ScalarRange: &clusteringpb.ScalarGroupRange{GroupId: 10}},
		},
		Spec: &clusteringpb.ClusterStatsSnapshot_Scalar{
			Scalar: &clusteringpb.ScalarClusterSpec{
				Ranges: []*clusteringpb.ScalarGroupRange{{GroupId: 10}},
			},
		},
	}
	_, err = NewSnapshotWithTopology(scalarSnap, testTopology())
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// F9: Reject out-of-order (group_id, cluster_local_id) such as (8,1), (7,2), (7,1) or (8,1), (7,1).
	_, err = NewVectorTopology([]int64{8, 7, 7}, []int32{1, 2, 1}, nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = NewVectorTopology([]int64{8, 7}, []int32{1, 1}, nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = NewSnapshotWithTopology(testSnapshot(), &VectorTopology{
		GroupIDs:        []int64{8, 7, 7},
		ClusterIDs:      []int32{1, 2, 1},
		DisableVersions: []int32{0, 0, 0},
	})
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// F11: Reject active normal group whose topology centroid slots are all disabled (even with DisabledCentroids == 0 for 0-row disabled slots).
	allEmptyDisabledTopo := &VectorTopology{
		GroupIDs:        []int64{7, 7, 8},
		ClusterIDs:      []int32{1, 2, 1},
		DisableVersions: []int32{1, 2, 0},
	}
	_, err = NewSnapshotWithTopology(testSnapshot(), allEmptyDisabledTopo)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestSuccessorZeroRowRatioOverflowAndMixOutputVersion(t *testing.T) {
	baseMeta := testSnapshot()
	baseMeta.AnalyzeTime = 123456789
	base, err := NewSnapshot(baseMeta)
	require.NoError(t, err)

	next := proto.Clone(baseMeta).(*clusteringpb.ClusterStatsSnapshot)
	next.Version = 4
	next.GetVector().CentroidsFile = "files/cluster_snapshot/1/2/channel/100/1/4-att2/centroids.parquet"
	next.GetVector().HeadIndexFiles = []string{"files/cluster_snapshot/1/2/channel/100/1/4-att2/head/index"}
	require.NoError(t, base.ValidateSuccessor(next))

	// Reject skipped version (3 -> 5).
	skipped := proto.Clone(next).(*clusteringpb.ClusterStatsSnapshot)
	skipped.Version = 5
	require.ErrorIs(t, base.ValidateSuccessor(skipped), merr.ErrServiceInternal)

	// Reject drifted analyze_time.
	driftedTS := proto.Clone(next).(*clusteringpb.ClusterStatsSnapshot)
	driftedTS.AnalyzeTime = 987654321
	require.ErrorIs(t, base.ValidateSuccessor(driftedTS), merr.ErrServiceInternal)

	// Reject 0-row active normal Vector group with non-zero ratios.
	zeroRowBadRatio := testSnapshot()
	zeroRowBadRatio.Groups[1].GroupTotalRows = 0
	zeroRowBadRatio.Groups[1].CrossClusterRatio = 0.05
	require.ErrorIs(t, ValidateSnapshot(zeroRowBadRatio), merr.ErrServiceInternal)

	// Reject int32 overflow wrap on sum(total_centroids).
	overflowSnap := testSnapshot()
	overflowSnap.Groups = []*clusteringpb.GroupState{
		{GroupId: 1, TotalCentroids: math.MaxInt32},
		{GroupId: 2, TotalCentroids: math.MaxInt32},
		{GroupId: 3, TotalCentroids: 5},
	}
	// In wrapping int32 arithmetic: MaxInt32 + MaxInt32 + 5 == -2 + 5 == 3.
	overflowSnap.GetVector().NumCentroids = 3
	require.ErrorIs(t, ValidateSnapshot(overflowSnap), merr.ErrServiceInternal)

	// ValidateMixOutputCluster enforces output version == min(inputs) on non-empty clustered outputs.
	in1 := &datapb.SegmentInfo{ClusterGroupId: 7, ClusterSnapshotVersion: 5}
	in2 := &datapb.SegmentInfo{ClusterGroupId: 7, ClusterSnapshotVersion: 2}
	minVer := MinClusterSnapshotVersion([]*datapb.SegmentInfo{in1, in2})
	require.Equal(t, int64(2), minVer)

	validOut := &datapb.SegmentInfo{ClusterGroupId: 7, ClusterSnapshotVersion: 2}
	require.NoError(t, ValidateMixOutputCluster(in1, validOut, 10, false, minVer))

	// Reject version 0, non-positive expectedMinVersion, or version newer than min(inputs).
	zeroVerOut := &datapb.SegmentInfo{ClusterGroupId: 7, ClusterSnapshotVersion: 0}
	require.ErrorIs(t, ValidateMixOutputCluster(in1, zeroVerOut, 10, false, minVer), merr.ErrDataIntegrity)
	require.ErrorIs(t, ValidateMixOutputCluster(in1, validOut, 10, false, 0), merr.ErrDataIntegrity)

	newerVerOut := &datapb.SegmentInfo{ClusterGroupId: 7, ClusterSnapshotVersion: 5}
	require.ErrorIs(t, ValidateMixOutputCluster(in1, newerVerOut, 10, false, minVer), merr.ErrDataIntegrity)

	// Empty unowned output and non-empty unclustered output remain allowed.
	require.NoError(t, ValidateMixOutputCluster(in1, &datapb.SegmentInfo{}, 0, false, minVer))
	require.NoError(t, ValidateMixOutputCluster(&datapb.SegmentInfo{}, &datapb.SegmentInfo{}, 10, false, 0))
}

func TestVectorSnapshotScalarSample(t *testing.T) {
	md := testSnapshot()
	vec := md.GetVector()
	dir := metautil.BuildClusterStatsSnapshotAttemptDir("files", 1, 2, "channel", 100, 1, 3, metautil.NewClusterSnapshotAttemptID())
	ref := &clusteringpb.ClusterSnapshotRef{Scope: md.Scope, Version: 3, Path: dir + metautil.ClusterSnapshotFile}
	vec.CentroidsFile = dir + metautil.ClusterCentroidsFile
	vec.HeadIndexFiles = []string{dir + "head/index"}
	validate := func() error { return ValidatePublicationArtifacts(md, nil, ref, "files") }
	require.NoError(t, validate()) // Init and old snapshots
	vec.ScalarSampleFile = dir + metautil.ClusterScalarSampleFile
	vec.ScalarSampleFileSize = MaxScalarSampleBytes
	vec.ScalarSampleRows = MaxScalarSampleRows
	require.NoError(t, validate())
	snap, err := NewSnapshot(md)
	require.NoError(t, err)
	raw, err := snap.MarshalBinary()
	require.NoError(t, err)
	decoded, err := UnmarshalSnapshot(raw)
	require.NoError(t, err)
	require.True(t, proto.Equal(md, decoded.Metadata()))

	for _, change := range []func(*clusteringpb.VectorClusterSpec){
		func(v *clusteringpb.VectorClusterSpec) { v.ScalarSampleFile = "" },
		func(v *clusteringpb.VectorClusterSpec) { v.ScalarSampleFileSize = 0 },
		func(v *clusteringpb.VectorClusterSpec) { v.ScalarSampleFileSize++ },
		func(v *clusteringpb.VectorClusterSpec) { v.ScalarSampleRows = 0 },
		func(v *clusteringpb.VectorClusterSpec) { v.ScalarSampleRows++ },
		func(v *clusteringpb.VectorClusterSpec) { v.CentroidsFile = v.ScalarSampleFile },
		func(v *clusteringpb.VectorClusterSpec) { v.HeadIndexFiles = []string{v.ScalarSampleFile} },
		func(v *clusteringpb.VectorClusterSpec) { v.ScalarSampleFile = dir + "other" },
		func(v *clusteringpb.VectorClusterSpec) {
			v.ScalarSampleFile = testSnapshot().GetVector().GetCentroidsFile()
		},
	} {
		md = decoded.Metadata()
		change(md.GetVector())
		require.Error(t, validate())
	}
	next := decoded.Metadata()
	next.Version++
	next.GetVector().CentroidsFile = "new/centroids.parquet"
	next.GetVector().HeadIndexFiles = []string{"new/head/index"}
	require.ErrorContains(t, snap.ValidateSuccessor(next), "reuse previous scalar sample")
	next.GetVector().ScalarSampleFile = "new/" + metautil.ClusterScalarSampleFile
	require.NoError(t, snap.ValidateSuccessor(next))
}
