//go:build cluster_backend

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

package compaction

import (
	"context"
	"net/http"
	"path"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/common/expfmt"
	prommodel "github.com/prometheus/common/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	dccatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/tests/integration"
	"github.com/milvus-io/milvus/tests/integration/cluster"
)

type globalIndexLifecycleSuite struct{ integration.MiniClusterSuite }

func (s *globalIndexLifecycleSuite) SetupSuite() {
	cfg := paramtable.Get()
	rootPath := "integration-globalindex-" + uuid.NewString()
	etcdCli, _ := kvfactory.GetEtcdAndPath()
	// Keys under NotFormatPrefix ("knowhere.") preserve dots in config lookup,
	// so seed etcd config directly rather than environment-variable stripping.
	_, err := etcdCli.Put(context.Background(), path.Join(rootPath, "config", cfg.KnowhereConfig.ClusterType.Key), analyzecgowrapper.TestClusterBackend())
	s.Require().NoError(err)
	s.WithClusterOptions(cluster.WithMetricsPorts(), cluster.WithRootPath(rootPath), cluster.WithEtcdCli(etcdCli))
	s.WithMilvusConfig("mq.type", "woodpecker")
	for _, key := range []string{"proxy.port", "proxy.internalPort", "proxy.http.port", "rootCoord.port", "queryCoord.port", "dataCoord.port", "queryNode.port", "dataNode.port", "streamingNode.port"} {
		s.WithMilvusConfig(key, strconv.Itoa(funcutil.GetAvailablePort()))
	}
	for _, key := range []string{cfg.CommonCfg.EnableVectorClusteringKey.Key, cfg.CommonCfg.UseVectorAsClusteringKey.Key, cfg.DataCoordCfg.ClusteringCompactionEnable.Key} {
		s.WithMilvusConfig(key, "true")
	}
	s.WithMilvusConfig(cfg.DataCoordCfg.TargetVecIndexVersion.Key, "11")
	s.WithMilvusConfig(cfg.DataCoordCfg.EnableAutoCompaction.Key, "false")
	s.WithMilvusConfig(cfg.DataCoordCfg.TaskCheckInterval.Key, "1")
	s.WithMilvusConfig(cfg.DataCoordCfg.ClusteringCompactionAutoEnable.Key, "false")
	s.WithMilvusConfig(cfg.DataCoordCfg.GlobalIndexClusterRatio.Key, "0.000244140625")
	s.MiniClusterSuite.SetupSuite()
}

func committedSortedL1Rows(views []*viewpb.DataViewOfCollection, segs []*datapb.SegmentInfo) int64 {
	var latest *viewpb.DataViewOfCollection
	for _, v := range views {
		if latest == nil || qviews.FromProtoDataVersion(v.GetDataVersion()).GT(qviews.FromProtoDataVersion(latest.GetDataVersion())) {
			latest = v
		}
	}
	published := make(map[int64]bool)
	for _, shard := range latest.GetShards() {
		for _, part := range shard.GetPartitions() {
			for _, member := range part.GetSegmentIds() {
				published[member] = true
			}
		}
	}
	var ready int64
	for _, seg := range segs {
		if published[seg.GetID()] && !seg.GetIsInvisible() && seg.GetState() == commonpb.SegmentState_Flushed && seg.GetLevel() == datapb.SegmentLevel_L1 && seg.GetIsSorted() {
			ready += seg.GetNumOfRows()
		}
	}
	return ready
}

func (s *globalIndexLifecycleSuite) TestPublicationAndQueries() {
	const dim, batch = 32, 8192
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	client := s.Cluster.MilvusClient
	name := "GlobalIndex" + funcutil.GenRandomStr()
	schema, err := proto.Marshal(ConstructVectorClusteringSchema(name, dim, false))
	s.Require().NoError(err)
	status, err := client.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: name, Schema: schema, ShardsNum: 1})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	info, err := client.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(info, err))
	id := info.GetCollectionID()
	metaRoot := path.Join(s.Cluster.RootPath(), "meta")
	catalog := dccatalog.NewCatalog(etcdkv.NewEtcdKV(s.Cluster.EtcdCli, metaRoot), "", metaRoot)
	// Reserve four slots for training, four for the first append, and one
	// for the second in every nine primary keys. After a mixed Sort, every
	// contiguous score sample sees examples from all three insertion rounds.
	insertAndSeal := func(rows, slots, first int, coordinate func(int) float32) {
		keys := make([]int64, rows)
		vectors := make([]float32, rows*dim)
		for i := range rows {
			keys[i] = int64(9*(i/slots) + first + i%slots + 1)
			vectors[i*dim] = coordinate(i)
		}
		pk := testutils.NewInt64FieldDataWithValue(integration.Int64Field, keys)
		field := testutils.NewFloatVectorFieldDataWithValue(integration.FloatVecField, vectors, dim)
		mutation, err := client.Insert(ctx, &milvuspb.InsertRequest{CollectionName: name, FieldsData: []*schemapb.FieldData{pk, field}, NumRows: uint32(rows)})
		s.Require().NoError(merr.CheckRPCCall(mutation, err))
		flush, err := client.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
		s.Require().NoError(merr.CheckRPCCall(flush, err))
		s.WaitForFlush(ctx, flush.GetFlushCollSegIDs()[name].GetData(), flush.GetCollFlushTs()[name], "", name)
		s.Require().Eventually(func() bool {
			segs, err := s.Cluster.ShowSegments(name)
			if err != nil {
				return false
			}
			// Sort writes a flushed, sorted, invisible segment before publication.
			// A manual Shuffle at that point can legitimately take just the old L2 group.
			views, err := catalog.ListDataViews(ctx, id)
			if err != nil {
				return false
			}
			return committedSortedL1Rows(views, segs) == int64(rows)
		}, time.Minute, time.Second)
	}
	// Two equally frequent positions produce two known R0 centers. Interleave primary
	// keys so that even a contiguous sample of a sorted segment sees both positions.
	insertAndSeal(batch, 4, 0, func(i int) float32 {
		if i%2 == 0 {
			return -10
		}
		return 10
	})
	status, err = client.CreateIndex(ctx, &milvuspb.CreateIndexRequest{CollectionName: name, FieldName: integration.FloatVecField, IndexName: "vector_index", ExtraParams: integration.ConstructIndexParam(dim, integration.IndexHNSW, metric.L2)})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.WaitForIndexBuilt(ctx, name, integration.FloatVecField)
	status, err = client.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.WaitForLoad(ctx, name)

	// Wait for the committed snapshot transition (TopologyReplace for R0, or
	// ClusterMaintenanceCompaction consuming committed Shuffle MCDP deltas).
	awaitCommit := func(previous *clusteringpb.ClusterSnapshotRef) *model.SegmentChangeGroup {
		var found *model.SegmentChangeGroup
		var lastRequest time.Time
		s.Require().Eventually(func() bool {
			listed, err := catalog.List(ctx, metastore.SegmentGroupType, nil, metastore.ListOptions{})
			if err != nil {
				return false
			}
			for _, v := range listed.Values {
				g := v.(*model.SegmentChangeGroup)
				if g.CollectionID == id && g.State == model.SegmentChangeStateCommitted && g.CommitTS > 0 && g.HasCluster() &&
					g.Cluster.PublishedSnapshot.GetVersion() > 0 &&
					proto.Equal(g.Cluster.ExpectedSnapshot, previous) &&
					!proto.Equal(g.Cluster.PublishedSnapshot, previous) {
					found = g
					return true
				}
			}
			if time.Since(lastRequest) >= 5*time.Second {
				lastRequest = time.Now()
				_, _ = client.ManualCompaction(ctx, &milvuspb.ManualCompactionRequest{CollectionID: id, MajorCompaction: true})
			}
			return false
		}, 2*time.Minute, time.Second)
		return found
	}
	awaitDeltaShuffle := func(pinned *clusteringpb.ClusterSnapshotRef) *model.SegmentChangeGroup {
		var found *model.SegmentChangeGroup
		var lastRequest time.Time
		s.Require().Eventually(func() bool {
			listed, err := catalog.List(ctx, metastore.SegmentGroupType, nil, metastore.ListOptions{})
			if err != nil {
				return false
			}
			for _, v := range listed.Values {
				g := v.(*model.SegmentChangeGroup)
				if g.CollectionID == id && g.State == model.SegmentChangeStateCommitted && g.CommitTS > 0 &&
					g.Source == model.SegmentChangeSourceClustering && g.HasCluster() &&
					g.Cluster.EffectiveKind() == model.ClusterChangeKindDeltaAppend &&
					proto.Equal(g.Cluster.ExpectedSnapshot, pinned) {
					found = g
					return true
				}
			}
			if time.Since(lastRequest) >= 5*time.Second {
				lastRequest = time.Now()
				_, _ = client.ManualCompaction(ctx, &milvuspb.ManualCompactionRequest{CollectionID: id, MajorCompaction: true})
			}
			return false
		}, 2*time.Minute, time.Second)
		return found
	}
	r0 := awaitCommit(nil).Cluster.PublishedSnapshot
	insertAndSeal(batch, 4, 4, func(int) float32 { return 100 })
	r1 := awaitCommit(r0).Cluster.PublishedSnapshot

	// At R1 the positive center has moved away from +10. Inserting extra L1 rows and
	// triggering manual compaction probes group score and co-repairs the stale L2 group
	// via AssignOnly Shuffle (DeltaAppend), then ClusterMaintenanceCompaction publishes r2.
	const extra = 2048
	insertAndSeal(extra, 1, 8, func(int) float32 { return -1000 })
	r2Group := awaitCommit(r1)
	plans, err := catalog.ListCompactionTask(ctx)
	s.Require().NoError(err)
	mixedFound := false
	for _, plan := range plans {
		if plan.GetType() == datapb.CompactionType_ClusteringCompaction &&
			plan.GetAnalyzeMode() == clusteringpb.AnalyzeMode_AssignOnly &&
			plan.GetTotalRows() == 2*batch+extra {
			mixedFound = true
		}
	}
	s.Require().True(mixedFound)
	r2 := r2Group.Cluster.PublishedSnapshot
	pure := awaitDeltaShuffle(r2)
	s.NotEqual(r2Group.SourceJobID, pure.SourceJobID)
	// Drain any delta produced by pure repair if rows migrated across buckets.
	if pure.Cluster.ProducedDelta != nil {
		_ = awaitCommit(r2)
	}
	// After pure repair stamps ClusterSnapshotVersion = r2.Version, no further repair is planned.
	resp, err := client.ManualCompaction(ctx, &milvuspb.ManualCompactionRequest{CollectionID: id, MajorCompaction: true})
	s.Require().NoError(merr.CheckRPCCall(resp, err))
	s.Require().EqualValues(-1, resp.GetCompactionID())
	params := integration.GetSearchParams(integration.IndexHNSW, metric.L2)
	// The head has two centroids. Explicitly set nprobe=1 (< K=2) so Head routing prunes one group.
	params["nprobe"] = 1
	search := integration.ConstructSearchRequest("", name, "", integration.FloatVecField, schemapb.DataType_FloatVector, nil, metric.L2, params, 4, dim, 10, -1)
	search.ConsistencyLevel = commonpb.ConsistencyLevel_Strong
	checkRead := func(check *require.Assertions) {
		res, err := client.Search(ctx, search)
		check.NoError(merr.CheckRPCCall(res, err))
		check.Len(res.GetResults().GetIds().GetIntId().GetData(), 40)
		count, err := client.Query(ctx, &milvuspb.QueryRequest{CollectionName: name, OutputFields: []string{"count(*)"}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong})
		check.NoError(merr.CheckRPCCall(count, err))
		check.Len(count.GetFieldsData(), 1)
		check.Equal([]int64{2*batch + extra}, count.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	}
	routed := func(check *require.Assertions) float64 {
		addr := "http://" + s.Cluster.DefaultStreamingNode().GetMetricsAddr() + "/metrics"
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr, nil)
		check.NoError(err)
		resp, err := http.DefaultClient.Do(req)
		check.NoError(err)
		defer resp.Body.Close()
		check.Equal(http.StatusOK, resp.StatusCode)
		parser := expfmt.NewTextParser(prommodel.LegacyValidation)
		families, err := parser.TextToMetricFamilies(resp.Body)
		check.NoError(err)
		var count float64
		for _, m := range families["milvus_streamingnode_cluster_head_scopes_total"].GetMetric() {
			for _, label := range m.GetLabel() {
				if label.GetName() == "outcome" && label.GetValue() == "routed" {
					count += m.GetCounter().GetValue()
				}
			}
		}
		return count
	}
	leafRouted := func(check *require.Assertions) float64 {
		addr := "http://" + s.Cluster.DefaultQueryNode().GetMetricsAddr() + "/metrics"
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr, nil)
		check.NoError(err)
		resp, err := http.DefaultClient.Do(req)
		check.NoError(err)
		defer resp.Body.Close()
		check.Equal(http.StatusOK, resp.StatusCode)
		parser := expfmt.NewTextParser(prommodel.LegacyValidation)
		families, err := parser.TextToMetricFamilies(resp.Body)
		check.NoError(err)
		var count float64
		for _, name := range []string{"internal_cluster_leaf_queries_total", "milvus_internal_cluster_leaf_queries_total"} {
			for _, m := range families[name].GetMetric() {
				for _, label := range m.GetLabel() {
					if label.GetName() == "outcome" && (label.GetValue() == "hinted" || label.GetValue() == "empty") {
						count += m.GetCounter().GetValue()
					}
				}
			}
		}
		return count
	}
	verifyRoute := func(enabled bool) {
		s.Require().EventuallyWithT(func(collect *assert.CollectT) {
			check := require.New(collect)
			before := routed(check)
			beforeLeaf := leafRouted(check)
			checkRead(check)
			after := routed(check)
			afterLeaf := leafRouted(check)
			if enabled {
				check.Greater(after, before, "search must reach the committed head on StreamingNode")
				check.Greater(afterLeaf, beforeLeaf, "search must execute hinted/pruned cluster leaf queries on QueryNode")
			} else {
				check.Equal(before, after, "ordinary search must leave the routed counter unchanged")
				check.Equal(beforeLeaf, afterLeaf, "ordinary search must leave the hinted leaf counter unchanged")
			}
		}, 30*time.Second, time.Second)
	}
	verifyRoute(true)
	// Probing all K clusters selects ordinary leaf search on the same pinned view.
	params["nprobe"] = 2
	search = integration.ConstructSearchRequest("", name, "", integration.FloatVecField, schemapb.DataType_FloatVector, nil, metric.L2, params, 4, dim, 10, -1)
	search.ConsistencyLevel = commonpb.ConsistencyLevel_Strong
	verifyRoute(false)
}

func TestGlobalIndexLifecycle(t *testing.T) { suite.Run(t, new(globalIndexLifecycleSuite)) }

func TestGlobalIndexLifecycleWaitsForCommittedSort(t *testing.T) {
	view := func(v int64, ids ...int64) *viewpb.DataViewOfCollection {
		return &viewpb.DataViewOfCollection{
			DataVersion: &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: v},
			Shards:      []*viewpb.DataViewOfShard{{Partitions: []*viewpb.DataViewOfPartition{{SegmentIds: ids}}}},
		}
	}
	sorted := &datapb.SegmentInfo{ID: 42, NumOfRows: 2048, IsSorted: true, IsInvisible: true, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1}
	records := []*datapb.SegmentInfo{sorted}
	require.Zero(t, committedSortedL1Rows([]*viewpb.DataViewOfCollection{view(2, 42)}, records))
	sorted.IsInvisible = false
	require.Zero(t, committedSortedL1Rows([]*viewpb.DataViewOfCollection{view(3, 99), view(2, 42)}, records))
	require.EqualValues(t, 2048, committedSortedL1Rows([]*viewpb.DataViewOfCollection{view(2, 99), view(3, 42)}, records))
}
