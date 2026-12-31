package datacoord

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type flushStatsKV struct {
	kv.MetaKv
	loseResponse bool
	publications []map[string]string
}

func (k *flushStatsKV) MultiSaveAndRemove(ctx context.Context, saves map[string]string, removes []string, guards ...predicates.Predicate) error {
	global := false
	for key := range saves {
		global = global || strings.Contains(key, "/global-stats/")
	}
	if global {
		k.publications = append(k.publications, saves)
	}
	if err := k.MetaKv.MultiSaveAndRemove(ctx, saves, removes, guards...); err != nil {
		return err
	}
	if global && k.loseResponse {
		k.loseResponse = false
		return merr.WrapErrServiceUnavailableMsg("lost commit response")
	}
	return nil
}

func TestSaveBinlogPathsAdoptsGlobalStatsAtomically(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()
	owner := mockey.Mock((*snmanager.StreamingNodeManager).GetLatestWALLocated).Return(int64(0), nil).Build()
	defer owner.UnPatch()
	for _, withView := range []bool{false, true} {
		t.Run(fmt.Sprintf("view_%t", withView), func(t *testing.T) {
			store := &flushStatsKV{MetaKv: meta.NewMetaMemoryKV()}
			catalog := datacoordkv.NewCatalog(store, "")
			collections := meta.NewMetaStoreWithCollections(catalog, 100)
			collections.PutCollection(&meta.CollectionInfo{ID: 100, Partitions: []int64{10}, VChannelNames: []string{"ch1"}, Schema: meta.GlobalStatsTestSchema(102, 103)})
			m, err := meta.NewMeta(ctx, catalog, nil, collections, nil, meta.NoDomainMetas)
			require.NoError(t, err)
			require.NoError(t, m.RecoverGlobalStats(ctx))
			t.Cleanup(m.CloseManifestCommitExecutor)
			require.False(t, m.HasGlobalStats(100, "ch1"))
			_, err = m.EnsureGlobalStats(100, []string{"ch1"}, meta.GlobalStatsTestSchema(102, 103))
			require.NoError(t, err)
			// Registration is durable before a writer can flush. Fault only the first flush.
			store.publications = nil
			store.loseResponse = true
			trigger := compaction.NewMockTrigger(t)
			trigger.EXPECT().TriggerCompaction(mock.Anything, mock.Anything).Return(int64(0), nil)
			s := &Server{meta: m, flushCh: make(chan int64, 8), compactionTrigger: trigger}
			s.stateCode.Store(commonpb.StateCode_Healthy)
			if withView {
				manager := dataview.NewManager(catalog, nil)
				_, err := manager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 100, VChannels: []string{"ch1"}})
				require.NoError(t, err)
				s.dataViewManager = manager
			}
			request := func(id int64, dmlTs uint64) *datapb.SaveBinlogPathsRequest {
				require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID: id, CollectionID: 100, PartitionID: 10, InsertChannel: "ch1", NumOfRows: 2,
					State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV2,
				})))
				return &datapb.SaveBinlogPathsRequest{
					CollectionID: 100, PartitionID: 10, SegmentID: id, Channel: "ch1",
					CheckPoints: []*datapb.CheckPoint{{SegmentID: id, NumOfRows: 2, Position: &msgpb.MsgPosition{Timestamp: dmlTs, MsgID: []byte{1}}}},
					Flushed:     true, WithFullBinlogs: true, SegLevel: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV2,
					Field2BinlogPaths: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: id, EntriesNum: 2}}}},
					GlobalStats: []*datapb.GlobalStatsDelta{
						{FieldId: 102, Format: "map", FileIds: []int64{id*10 + 102}},
						{FieldId: 103, Format: "map", FileIds: []int64{id*10 + 103}},
					},
				}
			}
			flush := func(req *datapb.SaveBinlogPathsRequest) {
				status, err := s.SaveBinlogPaths(ctx, proto.CloneOf(req))
				require.NoError(t, merr.CheckRPCCall(status, err))
			}
			first := request(10, 50)
			if !withView {
				status, err := s.SaveBinlogPaths(ctx, proto.CloneOf(first))
				require.ErrorIs(t, merr.CheckRPCCall(status, err), merr.ErrServiceUnavailable)
			}
			flush(first)
			require.Len(t, store.publications, 2, "lost ACK retries the same after-image")
			require.Equal(t, store.publications[0], store.publications[1])
			batch := store.publications[0]
			counts := make(map[string]int)
			for key := range batch {
				require.False(t, strings.HasSuffix(key, "/info"), "flush preserves the registered baselines")
				for _, prefix := range []string{"datacoord-meta/global-stats/", "datacoord-meta/global-stats/update/", datacoordkv.SegmentPrefix + "/", metastore.DataViewType.Root() + "/"} {
					if strings.HasPrefix(key, prefix) {
						counts[prefix]++
					}
				}
			}
			require.Equal(t, 6, counts["datacoord-meta/global-stats/"], "each field commits its diff, version and coverage with the segment")
			require.Zero(t, counts["datacoord-meta/global-stats/update/"])
			require.Equal(t, 1, counts[datacoordkv.SegmentPrefix+"/"])
			if withView {
				require.Equal(t, 1, counts[metastore.DataViewType.Root()+"/"], "DataView shares the same transaction")
			}
			segments, err := metastore.ListSegments(ctx, catalog, 100, "")
			require.NoError(t, err)
			require.Equal(t, commonpb.SegmentState_Flushed, segments[0].State)
			if withView {
				require.NotNil(t, segments[0].SealedAtDataVersion)
			}
			flush(request(20, 99))
			flush(first)
			require.Len(t, store.publications, 3)
			if !withView {
				manager := dataview.NewManager(catalog, nil)
				_, err := manager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 100, VChannels: []string{"ch1"}})
				require.NoError(t, err)
				s.dataViewManager = manager
				// Enabling DataView later cannot fabricate the missing publication version.
				for _, globals := range [][]*datapb.GlobalStatsDelta{nil, first.GetGlobalStats()} {
					replay := proto.CloneOf(first)
					replay.GlobalStats = globals
					status, err := s.SaveBinlogPaths(ctx, replay)
					require.ErrorContains(t, merr.CheckRPCCall(status, err), "has no publication version")
				}
				require.Len(t, store.publications, 3)
				s.dataViewManager = nil
			}
			heads, err := metastore.ListGlobalStats(ctx, catalog)
			require.NoError(t, err)
			require.Len(t, heads, 2)
			fields := make([]int64, 0, len(heads))
			for _, head := range heads {
				require.Equal(t, model.GlobalStatsKey{CollectionID: 100, VChannel: "ch1", FieldID: head.Key.FieldID, GlobalID: 1}, head.Key)
				fields = append(fields, head.Key.FieldID)
				require.Equal(t, int64(2), head.Version)
				require.Len(t, head.Partitions[0].Diffs[model.GlobalStatsSegment], 2)
				selected := m.SelectGlobalStatsCompactionInputs(head, 1, 0, nil)
				require.NotNil(t, selected)
				input := selected.Partitions[0]
				require.Len(t, input.Diffs[model.GlobalStatsSegment], 2)
				require.EqualValues(t, 50, input.Diffs[model.GlobalStatsSegment][first.GetSegmentID()].DmlTs)
				require.EqualValues(t, 99, input.Diffs[model.GlobalStatsSegment][20].DmlTs)
				mainID := 1000 + head.Key.FieldID*10
				_, applied, err := m.ApplyGlobalStatsCompaction(ctx, &model.GlobalStatsCompactionUpdate{
					Key: head.Key, OperationID: mainID - 1, OutputMain: mainID,
					Partitions: []model.GlobalStatsCompactionPartition{{PartitionID: input.PartitionID, InputDiffs: slices.Collect(input.Diffs.Resources()), OutputMain: mainID + 1}},
				})
				require.NoError(t, err)
				require.True(t, applied)
			}
			require.ElementsMatch(t, []int64{102, 103}, fields)
			// Replay after restart, when the first owner already lives only in main.
			before := len(store.publications)
			recovered, err := meta.NewMeta(ctx, catalog, nil, collections, nil, meta.NoDomainMetas)
			require.NoError(t, err)
			require.NoError(t, recovered.RecoverGlobalStats(ctx))
			t.Cleanup(recovered.CloseManifestCommitExecutor)
			s.meta = recovered
			flush(first)
			first.GlobalStats[0].FileIds[0] = 999
			status, err := s.SaveBinlogPaths(ctx, first)
			require.NoError(t, merr.CheckRPCCall(status, err), "a completed flush does not admit new Global contributions")
			require.Len(t, store.publications, before)
			heads, err = metastore.ListGlobalStats(ctx, catalog)
			require.NoError(t, err)
			for _, head := range heads {
				require.EqualValues(t, 3, head.Version)
				require.Empty(t, head.Partitions[0].Diffs)
				require.EqualValues(t, 99, head.MainDmlTs)
			}
			require.NoError(t, recovered.DropPartitionSegmentsInChannel(ctx, "ch1", []int64{10}))
			before = len(store.publications)
			flush(first)
			require.Len(t, store.publications, before, "dropped partition replay must not admit Global contributions")
			require.NoError(t, recovered.DropSegment(ctx, first.GetSegmentID()))
			status, err = s.SaveBinlogPaths(ctx, first)
			require.ErrorIs(t, merr.CheckRPCCall(status, err), merr.ErrSegmentNotFound)
			require.Len(t, store.publications, before)
		})
	}
}

func TestGlobalStatsFlushRejectsNonFinalAndIncompleteRequests(t *testing.T) {
	req := &datapb.SaveBinlogPathsRequest{
		CollectionID: 1, PartitionID: 2, SegmentID: 3, Channel: "ch",

		Flushed: true, WithFullBinlogs: true, SegLevel: datapb.SegmentLevel_L1,
		GlobalStats: []*datapb.GlobalStatsDelta{{FieldId: 102, Format: "map", FileIds: []int64{3}}},
	}
	for _, mutate := range []func(*datapb.SaveBinlogPathsRequest){
		func(r *datapb.SaveBinlogPathsRequest) { r.Flushed = false },
		func(r *datapb.SaveBinlogPathsRequest) { r.Dropped = true },
		func(r *datapb.SaveBinlogPathsRequest) { r.SegLevel = datapb.SegmentLevel_L0 },
		func(r *datapb.SaveBinlogPathsRequest) { r.GlobalStats = append(r.GlobalStats, r.GlobalStats[0]) },
		func(r *datapb.SaveBinlogPathsRequest) { r.GlobalStats[0].FileIds[0] = 0 },
	} {
		bad := proto.CloneOf(req)
		mutate(bad)
		_, err := globalStatsFlushOperator(bad)
		require.Error(t, err)
	}
}
