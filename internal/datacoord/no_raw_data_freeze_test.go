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

package datacoord

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/externalrefresh"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/stats"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	datacatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func noRawDataMeta(t *testing.T) *meta.Meta {
	return &meta.Meta{
		Ctx: t.Context(), Catalog: datacatalog.NewCatalog(meta.NewMetaMemoryKV(), "", ""),
		Collections: typeutil.NewConcurrentMap[int64, *meta.CollectionInfo](), Segments: meta.NewSegmentsInfo(),
	}
}

func noRawDataSegment(id int64) *meta.SegmentInfo {
	return meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: id, CollectionID: 1, PartitionID: 1, Level: datapb.SegmentLevel_L1,
		State: commonpb.SegmentState_Flushed, NumOfRows: 2000,
	})
}

func noRawDataFreezeFixture(t *testing.T) (*Server, *index.IndexMeta) {
	t.Helper()
	m := noRawDataMeta(t)
	m.AddCollection(&meta.CollectionInfo{ID: 1, Schema: &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}},
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "pk"},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec"},
			{FieldID: 102, Name: "tag", DataType: schemapb.DataType_Int64, ExternalField: "tag"},
		},
	}})
	im := newReadinessIndexMeta(1, map[int64]*model.Index{
		10: {CollectionID: 1, FieldID: 101, IndexID: 10, IndexName: "vec_idx", IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}}},
		11: {CollectionID: 1, FieldID: 101, IndexID: 11, IndexName: "deleted_idx", IsDeleted: true},
	}, nil)
	m.IndexCatalog = im
	s := &Server{
		ctx:                              t.Context(),
		meta:                             m,
		externalCollectionRefreshManager: &externalrefresh.Manager{},
	}
	s.indexMeta = im
	var err error
	s.statsTaskMeta, err = stats.NewStatsTaskMeta(t.Context(), m.Catalog)
	require.NoError(t, err)
	s.UpdateStateCode(commonpb.StateCode_Healthy)
	return s, im
}

func noRawDataFreezeBuild(segmentID, indexID, buildID int64, state commonpb.IndexState, indexType string, hasArtifact, deleted bool) *model.SegmentIndex {
	var keys []string
	if hasArtifact {
		keys = []string{"index_file"}
	}
	return &model.SegmentIndex{
		CollectionID: 1, PartitionID: 1, SegmentID: segmentID, IndexID: indexID, BuildID: buildID,
		IndexState: state, IndexType: indexType, IndexFileKeys: keys, IsDeleted: deleted,
	}
}

func TestValidateNoRawDataFreezeGates(t *testing.T) {
	t.Run("active_refresh_rejected", func(t *testing.T) {
		s, _ := noRawDataFreezeFixture(t)
		patch := mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(&datapb.ExternalCollectionRefreshJob{JobId: 99}).Build()
		defer patch.UnPatch()
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrServiceNotReady)
	})

	t.Run("zero_rows_rejected", func(t *testing.T) {
		s, _ := noRawDataFreezeFixture(t)
		patch := mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(nil).Build()
		defer patch.UnPatch()
		pendingPatch := mockey.Mock((*externalrefresh.Manager).HasPendingSchemaPublish).Return(int64(0), false).Build()
		defer pendingPatch.UnPatch()
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrParameterInvalid)
	})

	t.Run("cold_meta_cache_falls_back_to_handler", func(t *testing.T) {
		s, im := noRawDataFreezeFixture(t)
		coll := s.meta.GetCollection(1)
		s.meta.Collections.Remove(1)
		require.Nil(t, s.meta.GetCollection(1))
		s.handler = &ServerHandler{s: s}

		refreshPatch := mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(nil).Build()
		defer refreshPatch.UnPatch()
		pendingPatch := mockey.Mock((*externalrefresh.Manager).HasPendingSchemaPublish).Return(int64(0), false).Build()
		defer pendingPatch.UnPatch()

		// Before first refresh, cold cache loads schema via handler and reports zero rows (not service not ready).
		getColl := mockey.Mock((*ServerHandler).GetCollection).Return(coll, nil).Build()
		err := s.validateNoRawDataFreeze(t.Context(), 1)
		getColl.UnPatch()
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "zero rows")

		// After coordinator restart with finished segment/index, cold cache loads schema via handler and succeeds.
		s.meta.Segments.SetSegment(1, noRawDataSegment(1))
		require.NoError(t, im.AddSegmentIndex(t.Context(), noRawDataFreezeBuild(1, 10, 101, commonpb.IndexState_Finished, "HNSW", true, false)))
		getColl = mockey.Mock((*ServerHandler).GetCollection).Return(coll, nil).Build()
		require.NoError(t, s.validateNoRawDataFreeze(t.Context(), 1))
		getColl.UnPatch()

		// Missing collection preserves ErrCollectionNotFound; transient error preserves ErrServiceUnavailable.
		getColl = mockey.Mock((*ServerHandler).GetCollection).Return(nil, merr.WrapErrCollectionNotFound(1)).Build()
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrCollectionNotFound)
		getColl.UnPatch()

		getColl = mockey.Mock((*ServerHandler).GetCollection).Return(nil, merr.WrapErrServiceUnavailable("rootcoord busy")).Build()
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrServiceUnavailable)
		getColl.UnPatch()
	})

	t.Run("zero_row_segment_rejected_with_data_integrity", func(t *testing.T) {
		s, _ := noRawDataFreezeFixture(t)
		patch := mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(nil).Build()
		defer patch.UnPatch()
		pendingPatch := mockey.Mock((*externalrefresh.Manager).HasPendingSchemaPublish).Return(int64(0), false).Build()
		defer pendingPatch.UnPatch()
		seg := noRawDataSegment(1)
		seg.NumOfRows = 0
		s.meta.Segments.SetSegment(1, seg)
		err := s.validateNoRawDataFreeze(t.Context(), 1)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.Equal(t, merr.SystemError, merr.GetErrorType(err))
	})

	t.Run("pending_refresh_schema_publish_rejected", func(t *testing.T) {
		s, _ := noRawDataFreezeFixture(t)
		patch := mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(nil).Build()
		defer patch.UnPatch()
		pendingPatch := mockey.Mock((*externalrefresh.Manager).HasPendingSchemaPublish).Return(int64(77), true).Build()
		defer pendingPatch.UnPatch()
		err := s.validateNoRawDataFreeze(t.Context(), 1)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		require.ErrorContains(t, err, "external schema update is still pending")
	})

	t.Run("unpublished_segment_change_group", func(t *testing.T) {
		refresh := mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(nil).Build()
		defer refresh.UnPatch()
		for _, state := range []model.SegmentChangeState{model.SegmentChangeStateStaged, model.SegmentChangeStateReady} {
			s, _ := noRawDataFreezeFixture(t)
			group := meta.NewTestGroup()
			group.CollectionID = 1
			group.State = state
			require.NoError(t, s.meta.AddSegmentChangeGroup(t.Context(), group))
			err := s.validateNoRawDataFreeze(t.Context(), 1)
			require.ErrorIs(t, err, merr.ErrServiceNotReady)
			require.ErrorContains(t, err, "segment change group")
		}
	})

	t.Run("every_live_segment_needs_its_own_build", func(t *testing.T) {
		s, im := noRawDataFreezeFixture(t)
		refresh := mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(nil).Build()
		defer refresh.UnPatch()
		for _, id := range []int64{1, 2} {
			s.meta.Segments.SetSegment(id, noRawDataSegment(id))
		}
		require.NoError(t, im.AddSegmentIndex(t.Context(), noRawDataFreezeBuild(1, 10, 101, commonpb.IndexState_Finished, "HNSW", true, false)))
		err := s.validateNoRawDataFreeze(t.Context(), 1)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		require.ErrorContains(t, err, "segment 2")
		require.NoError(t, im.AddSegmentIndex(t.Context(), noRawDataFreezeBuild(2, 10, 102, commonpb.IndexState_Finished, "HNSW", true, false)))
		require.NoError(t, s.validateNoRawDataFreeze(t.Context(), 1))
	})

	t.Run("missing_vector_index_definition_rejected", func(t *testing.T) {
		s, im := noRawDataFreezeFixture(t)
		patch := mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(nil).Build()
		defer patch.UnPatch()
		pendingPatch := mockey.Mock((*externalrefresh.Manager).HasPendingSchemaPublish).Return(int64(0), false).Build()
		defer pendingPatch.UnPatch()
		s.meta.Segments.SetSegment(1, noRawDataSegment(1))
		delete(im.Indexes[1], 10)
		err := s.validateNoRawDataFreeze(t.Context(), 1)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "requires an ANN index")
	})

	t.Run("vector_build_validation_matrix", func(t *testing.T) {
		defer mockey.Mock(mockey.GetMethod(vecindexmgr.GetVecIndexMgrInstance(), "GetFeature")).
			When(func(typ string) bool { return typ == "CARDINAL_TIERED" }).
			Return(uint64(0), true).Build().UnPatch()

		for _, tc := range []struct {
			name string

			replacement    *model.SegmentIndex
			override       string
			firstType      string
			firstArtifact  bool
			definitionType string
			wantErr        error
			wantSystem     bool
			wantContains   string
		}{
			{name: "valid_hnsw", firstType: "HNSW", firstArtifact: true},
			{name: "valid_ivf_pq", firstType: "IVF_PQ", firstArtifact: true},
			{name: "registered_plugin", firstType: "CARDINAL_TIERED", firstArtifact: true},
			{name: "registered_plugin_override", definitionType: "DISKANN", override: "CARDINAL_TIERED", firstType: "CARDINAL_TIERED", firstArtifact: true},
			{name: "unknown_actual_type", firstType: "UNKNOWN_ANN", firstArtifact: true, wantErr: merr.ErrIndexNotSupported},
			{name: "valid_diskann_override_scann", definitionType: "DISKANN", override: "SCANN", firstType: "SCANN", firstArtifact: true},
			{name: "gpu_brute_force", firstType: "GPU_BRUTE_FORCE", firstArtifact: true, wantErr: merr.ErrIndexNotSupported},
			{name: "unsupported_definition_flat", definitionType: "FLAT", firstType: "HNSW", firstArtifact: true, wantErr: merr.ErrParameterInvalid},
			{name: "unsupported_definition_scann_dvr", definitionType: "SCANN_DVR", firstType: "HNSW", firstArtifact: true, wantErr: merr.ErrParameterInvalid},
			{name: "excluded_override_flat", override: "FLAT", firstType: "HNSW", firstArtifact: true, wantErr: merr.ErrParameterInvalid},
			{name: "missing_actual_type", firstArtifact: true, wantErr: merr.ErrIndexNotSupported},
			{name: "unsupported_actual_flat", firstType: "FLAT", firstArtifact: true, wantErr: merr.ErrIndexNotSupported},
			{name: "unsupported_actual_bin_flat", firstType: "BIN_FLAT", firstArtifact: true, wantErr: merr.ErrIndexNotSupported},
			{name: "artifactless_finished", firstType: "HNSW", wantErr: merr.ErrDataIntegrity, wantSystem: true},
			{name: "newest_unissued", firstType: "HNSW", firstArtifact: true, replacement: noRawDataFreezeBuild(1, 10, 102, commonpb.IndexState_Unissued, "HNSW", false, false), wantErr: merr.ErrServiceNotReady, wantSystem: true},
			{name: "newest_failed", firstType: "HNSW", firstArtifact: true, replacement: func() *model.SegmentIndex {
				b := noRawDataFreezeBuild(1, 10, 102, commonpb.IndexState_Failed, "HNSW", false, false)
				b.FailReason = "all-null vector domain"
				return b
			}(), wantErr: merr.ErrIndexBuildFailed, wantSystem: true, wantContains: "all-null vector domain"},
			{name: "newest_deleted", firstType: "HNSW", firstArtifact: true, replacement: noRawDataFreezeBuild(1, 10, 102, commonpb.IndexState_Finished, "HNSW", true, true), wantErr: merr.ErrServiceNotReady, wantSystem: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s, im := noRawDataFreezeFixture(t)
				patch := mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(nil).Build()
				defer patch.UnPatch()
				pendingPatch := mockey.Mock((*externalrefresh.Manager).HasPendingSchemaPublish).Return(int64(0), false).Build()
				defer pendingPatch.UnPatch()

				seg := noRawDataSegment(1)
				build := noRawDataFreezeBuild(1, 10, 101, commonpb.IndexState_Finished, tc.firstType, tc.firstArtifact, false)
				definition := im.Indexes[1][10]
				if tc.definitionType != "" {
					definition.IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: tc.definitionType}}
				}
				if tc.override != "" {
					definition.IndexParams = append(definition.IndexParams, &commonpb.KeyValuePair{Key: paramtable.OverrideIndexTypeKey, Value: tc.override})
				}
				require.NoError(t, im.AddSegmentIndex(t.Context(), build))
				s.meta.Segments.SetSegment(1, seg)
				if tc.replacement != nil {
					require.NoError(t, im.AddSegmentIndex(t.Context(), tc.replacement))
				}

				err := s.validateNoRawDataFreeze(t.Context(), 1)
				if tc.wantErr != nil {
					require.ErrorIs(t, err, tc.wantErr)
					if tc.wantSystem {
						require.Equal(t, merr.SystemError, merr.GetErrorType(err))
					}
					if tc.wantErr == merr.ErrIndexBuildFailed {
						require.False(t, merr.IsRetryableErr(err))
					}
					if tc.wantContains != "" {
						require.ErrorContains(t, err, tc.wantContains)
					}
					return
				}
				require.NoError(t, err)
			})
		}
	})

	t.Run("optional_scalar_index_must_also_finish", func(t *testing.T) {
		s, im := noRawDataFreezeFixture(t)
		patch := mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(nil).Build()
		defer patch.UnPatch()
		pendingPatch := mockey.Mock((*externalrefresh.Manager).HasPendingSchemaPublish).Return(int64(0), false).Build()
		defer pendingPatch.UnPatch()

		im.Indexes[1][20] = &model.Index{
			CollectionID: 1, FieldID: 102, IndexID: 20, IndexName: "tag_idx",
			IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}},
		}
		seg := noRawDataSegment(1)
		s.meta.Segments.SetSegment(1, seg)

		annBuild := noRawDataFreezeBuild(1, 10, 101, commonpb.IndexState_Finished, "HNSW", true, false)
		require.NoError(t, im.AddSegmentIndex(t.Context(), annBuild))

		// Scalar index not yet built -> ErrServiceNotReady.
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrServiceNotReady)

		// Scalar index failed -> non-retriable ErrIndexBuildFailed (SystemError) with reason.
		scalarFailed := noRawDataFreezeBuild(1, 20, 201, commonpb.IndexState_Failed, "INVERTED", false, false)
		scalarFailed.FailReason = "corrupt column"
		require.NoError(t, im.AddSegmentIndex(t.Context(), scalarFailed))
		err := s.validateNoRawDataFreeze(t.Context(), 1)
		require.ErrorIs(t, err, merr.ErrIndexBuildFailed)
		require.Equal(t, merr.SystemError, merr.GetErrorType(err))
		require.False(t, merr.IsRetryableErr(err))
		require.ErrorContains(t, err, "corrupt column")

		// Scalar index finished -> freeze succeeds.
		scalarDone := noRawDataFreezeBuild(1, 20, 202, commonpb.IndexState_Finished, "INVERTED", true, false)
		require.NoError(t, im.AddSegmentIndex(t.Context(), scalarDone))
		require.NoError(t, s.validateNoRawDataFreeze(t.Context(), 1))
	})

	t.Run("ttl_field_requires_finished_visible_stl_sort", func(t *testing.T) {
		newTTLServer := func() (*Server, *index.IndexMeta) {
			s, im := noRawDataFreezeFixture(t)
			coll := s.meta.GetCollection(1)
			coll.Schema.Properties = append(coll.Schema.Properties, &commonpb.KeyValuePair{Key: common.CollectionTTLFieldKey, Value: "expire_at"})
			coll.Schema.Fields = append(coll.Schema.Fields, &schemapb.FieldSchema{
				FieldID: 103, Name: "expire_at", DataType: schemapb.DataType_Timestamptz, ExternalField: "expire_at", Nullable: true,
			})
			s.meta.AddCollection(coll)
			seg := noRawDataSegment(1)
			s.meta.Segments.SetSegment(1, seg)
			require.NoError(t, im.AddSegmentIndex(t.Context(), noRawDataFreezeBuild(1, 10, 101, commonpb.IndexState_Finished, "HNSW", true, false)))
			return s, im
		}
		patch := mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(nil).Build()
		defer patch.UnPatch()
		pendingPatch := mockey.Mock((*externalrefresh.Manager).HasPendingSchemaPublish).Return(int64(0), false).Build()
		defer pendingPatch.UnPatch()

		// No scalar index on ttl_field -> ErrParameterInvalid.
		s, im := newTTLServer()
		err := s.validateNoRawDataFreeze(t.Context(), 1)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "STL_SORT")

		// Hidden STL_SORT index -> ErrParameterInvalid (not loaded by Proxy/QueryNode).
		im.Indexes[1][30] = &model.Index{
			CollectionID: 1, FieldID: 103, IndexID: 30, IndexName: "ttl_hidden",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "STL_SORT"},
				{Key: common.IndexVisibleKey, Value: "false"},
			},
		}
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrParameterInvalid)

		// Visible STL_SORT defined, not built yet -> ErrServiceNotReady.
		im.Indexes[1][30].IndexParams = []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}}
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrServiceNotReady)

		// Failed STL_SORT build -> non-retriable ErrIndexBuildFailed (SystemError).
		failedBuild := noRawDataFreezeBuild(1, 30, 301, commonpb.IndexState_Failed, "STL_SORT", false, false)
		failedBuild.FailReason = "ttl read error"
		require.NoError(t, im.AddSegmentIndex(t.Context(), failedBuild))
		err = s.validateNoRawDataFreeze(t.Context(), 1)
		require.ErrorIs(t, err, merr.ErrIndexBuildFailed)
		require.Equal(t, merr.SystemError, merr.GetErrorType(err))
		require.False(t, merr.IsRetryableErr(err))
		require.ErrorContains(t, err, "ttl read error")

		// Finished without artifacts -> ErrDataIntegrity.
		noArtifact := noRawDataFreezeBuild(1, 30, 302, commonpb.IndexState_Finished, "STL_SORT", false, false)
		require.NoError(t, im.AddSegmentIndex(t.Context(), noArtifact))
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrDataIntegrity)

		wrongType := noRawDataFreezeBuild(1, 30, 303, commonpb.IndexState_Finished, "INVERTED", true, false)
		require.NoError(t, im.AddSegmentIndex(t.Context(), wrongType))
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrIndexNotSupported)

		// Finished STL_SORT with artifacts -> Freeze succeeds.
		finishedBuild := noRawDataFreezeBuild(1, 30, 304, commonpb.IndexState_Finished, "STL_SORT", true, false)
		require.NoError(t, im.AddSegmentIndex(t.Context(), finishedBuild))
		require.NoError(t, s.validateNoRawDataFreeze(t.Context(), 1))
	})

	t.Run("enable_match_requires_finished_text_index_stats", func(t *testing.T) {
		newTextServer := func(tasks []*indexpb.StatsTask, textLogs map[int64]*datapb.TextIndexStats) *Server {
			s, im := noRawDataFreezeFixture(t)
			coll := s.meta.GetCollection(1)
			coll.Schema.Fields = append(coll.Schema.Fields, &schemapb.FieldSchema{
				FieldID: 104, Name: "caption", DataType: schemapb.DataType_VarChar, ExternalField: "caption", Nullable: true,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "128"},
					{Key: common.EnableMatchKey, Value: "true"},
					{Key: common.EnableAnalyzerKey, Value: "true"},
				},
			})
			s.meta.AddCollection(coll)
			seg := noRawDataSegment(1)
			seg.TextStatsLogs = textLogs
			s.meta.Segments.SetSegment(1, seg)
			require.NoError(t, im.AddSegmentIndex(t.Context(), noRawDataFreezeBuild(1, 10, 101, commonpb.IndexState_Finished, "HNSW", true, false)))
			for _, task := range tasks {
				require.NoError(t, s.meta.Catalog.SaveStatsTask(t.Context(), task))
			}
			stm, err := stats.NewStatsTaskMeta(t.Context(), s.meta.Catalog)
			require.NoError(t, err)
			s.statsTaskMeta = stm
			return s
		}
		patch := mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(nil).Build()
		defer patch.UnPatch()
		pendingPatch := mockey.Mock((*externalrefresh.Manager).HasPendingSchemaPublish).Return(int64(0), false).Build()
		defer pendingPatch.UnPatch()

		// Missing TextStatsLogs -> ErrServiceNotReady.
		s := newTextServer(nil, nil)
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrServiceNotReady)

		// Empty Files -> ErrServiceNotReady.
		s = newTextServer(nil, map[int64]*datapb.TextIndexStats{104: {FieldID: 104, BuildID: 500}})
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrServiceNotReady)

		// Active InProgress TextIndexJob blocks Freeze even if prior TextStatsLogs exist.
		validLogs := map[int64]*datapb.TextIndexStats{
			104: {FieldID: 104, BuildID: 500, Version: 1, Files: []string{"_stats/text_index.104/packed.v3"}},
		}
		s = newTextServer([]*indexpb.StatsTask{{
			TaskID: 501, CollectionID: 1, PartitionID: 1, SegmentID: 1,
			SubJobType: indexpb.StatsSubJob_TextIndexJob, State: indexpb.JobState_JobStateInProgress,
		}}, validLogs)
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrServiceNotReady)

		// Failed TextIndexJob -> non-retriable ErrIndexBuildFailed (SystemError) with reason.
		s = newTextServer([]*indexpb.StatsTask{{
			TaskID: 502, CollectionID: 1, PartitionID: 1, SegmentID: 1,
			SubJobType: indexpb.StatsSubJob_TextIndexJob, State: indexpb.JobState_JobStateFailed,
			FailReason: "analyzer error",
		}}, nil)
		err := s.validateNoRawDataFreeze(t.Context(), 1)
		require.ErrorIs(t, err, merr.ErrIndexBuildFailed)
		require.Equal(t, merr.SystemError, merr.GetErrorType(err))
		require.False(t, merr.IsRetryableErr(err))
		require.ErrorContains(t, err, "analyzer error")

		// The same failed task has no serving dependency once enable_match is disabled.
		coll := s.meta.GetCollection(1)
		caption := typeutil.GetFieldByName(coll.Schema, "caption")
		caption.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "128"}}
		s.meta.AddCollection(coll)
		require.NoError(t, s.validateNoRawDataFreeze(t.Context(), 1))

		// Finished TextIndexJob + non-empty Files -> Freeze succeeds.
		s = newTextServer([]*indexpb.StatsTask{{
			TaskID: 503, CollectionID: 1, PartitionID: 1, SegmentID: 1,
			SubJobType: indexpb.StatsSubJob_TextIndexJob, State: indexpb.JobState_JobStateFinished,
		}}, validLogs)
		require.NoError(t, s.validateNoRawDataFreeze(t.Context(), 1))
	})

	t.Run("json_key_stats_gated_before_freeze", func(t *testing.T) {
		newJSONServer := func(tasks []*indexpb.StatsTask, jsonLogs map[int64]*datapb.JsonKeyStats) *Server {
			s, im := noRawDataFreezeFixture(t)
			coll := s.meta.GetCollection(1)
			coll.Schema.Fields = append(coll.Schema.Fields, &schemapb.FieldSchema{
				FieldID: 105, Name: "payload", DataType: schemapb.DataType_JSON, ExternalField: "payload", Nullable: true,
			})
			s.meta.AddCollection(coll)
			seg := noRawDataSegment(1)
			seg.StorageVersion = storage.StorageV3
			seg.ManifestPath = "files/insert_log/1/1/1/_metadata/manifest-1.avro"
			seg.JsonKeyStats = jsonLogs
			s.meta.Segments.SetSegment(1, seg)
			require.NoError(t, im.AddSegmentIndex(t.Context(), noRawDataFreezeBuild(1, 10, 101, commonpb.IndexState_Finished, "HNSW", true, false)))
			for _, task := range tasks {
				require.NoError(t, s.meta.Catalog.SaveStatsTask(t.Context(), task))
			}
			stm, err := stats.NewStatsTaskMeta(t.Context(), s.meta.Catalog)
			require.NoError(t, err)
			s.statsTaskMeta = stm
			return s
		}
		patch := mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(nil).Build()
		defer patch.UnPatch()
		pendingPatch := mockey.Mock((*externalrefresh.Manager).HasPendingSchemaPublish).Return(int64(0), false).Build()
		defer pendingPatch.UnPatch()

		prevEnabled := Params.CommonCfg.EnabledJSONKeyStats.SwapTempValue("true")
		defer Params.CommonCfg.EnabledJSONKeyStats.SwapTempValue(prevEnabled)

		// Missing JsonKeyStats when enabled -> ErrServiceNotReady.
		s := newJSONServer(nil, nil)
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrServiceNotReady)

		// Outdated JsonKeyStats format -> ErrServiceNotReady.
		s = newJSONServer(nil, map[int64]*datapb.JsonKeyStats{
			105: {FieldID: 105, BuildID: 600, JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion - 1},
		})
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrServiceNotReady)

		// Active InProgress JsonKeyIndexJob blocks Freeze even when valid logs exist.
		validLogs := map[int64]*datapb.JsonKeyStats{
			105: {FieldID: 105, BuildID: 600, Version: 1, JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion, Files: []string{"meta.json"}},
		}
		s = newJSONServer([]*indexpb.StatsTask{{
			TaskID: 601, CollectionID: 1, PartitionID: 1, SegmentID: 1,
			SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob, State: indexpb.JobState_JobStateInProgress,
		}}, validLogs)
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrServiceNotReady)

		// Failed JsonKeyIndexJob -> non-retriable ErrIndexBuildFailed (SystemError) with reason.
		s = newJSONServer([]*indexpb.StatsTask{{
			TaskID: 602, CollectionID: 1, PartitionID: 1, SegmentID: 1,
			SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob, State: indexpb.JobState_JobStateFailed,
			FailReason: "shredding OOM",
		}}, nil)
		err := s.validateNoRawDataFreeze(t.Context(), 1)
		require.ErrorIs(t, err, merr.ErrIndexBuildFailed)
		require.Equal(t, merr.SystemError, merr.GetErrorType(err))
		require.False(t, merr.IsRetryableErr(err))
		require.ErrorContains(t, err, "shredding OOM")

		// Finished JsonKeyIndexJob + current format -> Freeze succeeds.
		s = newJSONServer([]*indexpb.StatsTask{{
			TaskID: 603, CollectionID: 1, PartitionID: 1, SegmentID: 1,
			SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob, State: indexpb.JobState_JobStateFinished,
		}}, validLogs)
		require.NoError(t, s.validateNoRawDataFreeze(t.Context(), 1))

		// Disabled EnabledJSONKeyStats still blocks active JsonKeyIndexJob, but allows Freeze once idle.
		Params.CommonCfg.EnabledJSONKeyStats.SwapTempValue("false")
		s = newJSONServer([]*indexpb.StatsTask{{
			TaskID: 604, CollectionID: 1, PartitionID: 1, SegmentID: 1,
			SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob, State: indexpb.JobState_JobStateInProgress,
		}}, nil)
		require.ErrorIs(t, s.validateNoRawDataFreeze(t.Context(), 1), merr.ErrServiceNotReady)

		s = newJSONServer(nil, nil)
		require.NoError(t, s.validateNoRawDataFreeze(t.Context(), 1))
	})
}

type frozenInspectorHandler struct {
	meta.Handler
	coll *meta.CollectionInfo
}

func (h *frozenInspectorHandler) GetCollection(context.Context, int64) (*meta.CollectionInfo, error) {
	return h.coll, nil
}

func TestIndexInspectorSkipsFrozenNoRawDataCollection(t *testing.T) {
	coll := &meta.CollectionInfo{
		ID: 1,
		Schema: &schemapb.CollectionSchema{
			Properties: []*commonpb.KeyValuePair{
				{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
				{Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"},
			},
			Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec"},
			},
		},
	}
	inspector := &index.IndexInspector{
		Handler: &frozenInspectorHandler{coll: coll},
	}
	seg := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: 1, CollectionID: 1}}
	idx := &model.Index{CollectionID: 1, FieldID: 101, IndexID: 10, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}}}
	gotColl, ok := inspector.CanCreateIndexForSegment(t.Context(), seg, idx)
	require.False(t, ok)
	require.Nil(t, gotColl)
}

func TestDataCoordFrozenAndNoRawDataControlPlaneGuards(t *testing.T) {
	t.Run("drop_index_fails_closed_when_collection_meta_missing", func(t *testing.T) {
		m := noRawDataMeta(t)
		im := newReadinessIndexMeta(999, map[int64]*model.Index{
			10: {CollectionID: 999, FieldID: 101, IndexID: 10, IndexName: "vec_idx"},
		}, nil)
		s := &Server{
			broker:      &noRawDataSchemaBroker{},
			ctx:         t.Context(),
			meta:        m,
			ddl:         &ddl.Callbacks{},
			domainMetas: domainMetas{indexMeta: im},
		}
		s.UpdateStateCode(commonpb.StateCode_Healthy)
		start := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(&noRawDataCreateIndexBroadcast{}, nil).Build()
		defer start.UnPatch()
		closeB := mockey.Mock((*noRawDataCreateIndexBroadcast).Close).Return().Build()
		defer closeB.UnPatch()
		bcast := mockey.Mock((*noRawDataCreateIndexBroadcast).Broadcast).Return(nil, nil).Build()
		defer bcast.UnPatch()

		status, err := s.DropIndex(t.Context(), &indexpb.DropIndexRequest{
			CollectionID: 999,
			IndexName:    "vec_idx",
		})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(status), merr.ErrCollectionNotFound)
		require.Zero(t, bcast.Times(), "DropIndex must fail closed rather than broadcast when collection meta is absent")
	})

	t.Run("drop_index_rejected_on_frozen_collection", func(t *testing.T) {
		m := noRawDataMeta(t)
		m.AddCollection(&meta.CollectionInfo{
			ID: 2,
			Schema: &schemapb.CollectionSchema{
				Name: "frozen_drop_idx",
				Properties: []*commonpb.KeyValuePair{
					{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
					{Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"},
				},
			},
		})
		im := newReadinessIndexMeta(2, map[int64]*model.Index{
			10: {CollectionID: 2, FieldID: 101, IndexID: 10, IndexName: "vec_idx"},
		}, nil)
		s := &Server{
			broker:      &noRawDataSchemaBroker{collection: m.GetCollection(2)},
			ctx:         t.Context(),
			meta:        m,
			ddl:         &ddl.Callbacks{},
			domainMetas: domainMetas{indexMeta: im},
		}
		s.UpdateStateCode(commonpb.StateCode_Healthy)
		start := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(&noRawDataCreateIndexBroadcast{}, nil).Build()
		defer start.UnPatch()
		closeB := mockey.Mock((*noRawDataCreateIndexBroadcast).Close).Return().Build()
		defer closeB.UnPatch()
		bcast := mockey.Mock((*noRawDataCreateIndexBroadcast).Broadcast).Return(nil, nil).Build()
		defer bcast.UnPatch()

		status, err := s.DropIndex(t.Context(), &indexpb.DropIndexRequest{
			CollectionID: 2,
			IndexName:    "vec_idx",
		})
		require.NoError(t, err)
		err = merr.Error(status)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "read-only")
		require.Zero(t, bcast.Times())
	})

	t.Run("create_index_rejects_deprecated_json_flat_on_no_raw_data", func(t *testing.T) {
		m := noRawDataMeta(t)
		m.AddCollection(&meta.CollectionInfo{
			ID: 1,
			Schema: &schemapb.CollectionSchema{
				Name: "no_raw_json",
				Properties: []*commonpb.KeyValuePair{
					{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
				},
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: 101, Name: "payload", DataType: schemapb.DataType_JSON, ExternalField: "payload"},
				},
			},
		})
		s := &Server{
			broker:      &noRawDataSchemaBroker{collection: m.GetCollection(1)},
			ctx:         t.Context(),
			meta:        m,
			ddl:         &ddl.Callbacks{},
			domainMetas: domainMetas{indexMeta: newReadinessIndexMeta(1, nil, nil)},
		}
		s.UpdateStateCode(commonpb.StateCode_Healthy)
		start := mockey.Mock((*ddl.Callbacks).StartBroadcastWithCollectionID).Return(&noRawDataCreateIndexBroadcast{}, nil).Build()
		defer start.UnPatch()
		closeB := mockey.Mock((*noRawDataCreateIndexBroadcast).Close).Return().Build()
		defer closeB.UnPatch()

		status, err := s.CreateIndex(t.Context(), &indexpb.CreateIndexRequest{
			CollectionID: 1,
			FieldID:      101,
			IndexName:    "json_flat_idx",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "INVERTED"},
				{Key: common.JSONCastTypeKey, Value: "JSON"},
				{Key: common.JSONPathKey, Value: ""},
			},
		})
		require.NoError(t, err)
		err = merr.Error(status)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "JSON flat index")
	})

	t.Run("batch_update_manifest_rejected_on_frozen_collection", func(t *testing.T) {
		m := noRawDataMeta(t)
		m.AddCollection(&meta.CollectionInfo{
			ID:           1,
			DatabaseName: "default",
			Schema: &schemapb.CollectionSchema{
				Name: "frozen_coll",
				Properties: []*commonpb.KeyValuePair{
					{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
					{Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"},
				},
			},
		})
		s := &Server{broker: &noRawDataSchemaBroker{collection: m.GetCollection(1)}, ctx: t.Context(), meta: m}
		s.UpdateStateCode(commonpb.StateCode_Healthy)

		status, err := s.BatchUpdateManifest(t.Context(), &datapb.BatchUpdateManifestRequest{
			CollectionId: 1,
			Items:        []*datapb.BatchUpdateManifestItem{{SegmentId: 10, ManifestVersion: 2}},
		})
		require.NoError(t, err)
		err = merr.Error(status)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "read-only")
	})

	t.Run("commit_backfill_result_rejected_on_no_raw_data_collection", func(t *testing.T) {
		m := noRawDataMeta(t)
		m.AddCollection(&meta.CollectionInfo{
			ID:           1,
			DatabaseName: "default",
			Schema: &schemapb.CollectionSchema{
				Name: "no_raw_coll",
				Properties: []*commonpb.KeyValuePair{
					{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
				},
			},
		})
		s := &Server{broker: &noRawDataSchemaBroker{collection: m.GetCollection(1)}, ctx: t.Context(), meta: m}
		s.UpdateStateCode(commonpb.StateCode_Healthy)
		loadPatch := mockey.Mock((*Server).loadBackfillResult).Return(&BackfillResult{
			CollectionID: 1,
			Segments:     map[string]BackfillSegment{"10": {Version: 2}},
		}, nil).Build()
		defer loadPatch.UnPatch()

		resp, err := s.CommitBackfillResult(t.Context(), &datapb.CommitBackfillResultRequest{ResultPath: "backfill/result.json"})
		require.NoError(t, err)
		err = merr.Error(resp.GetStatus())
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "no-raw-data collection")
		require.Equal(t, int32(1), resp.GetFailedSegments())
	})
}

type freezeTestScheduler struct{ task.GlobalScheduler }

func TestFreezeFenceSerializesStatsSubmission(t *testing.T) {
	s, im := noRawDataFreezeFixture(t)
	seg := noRawDataSegment(1)
	s.meta.Segments.SetSegment(1, seg)
	require.NoError(t, im.AddSegmentIndex(t.Context(), noRawDataFreezeBuild(1, 10, 101, commonpb.IndexState_Finished, "HNSW", true, false)))
	defer mockey.Mock((*externalrefresh.Manager).GetActiveJobByCollectionID).Return(nil).Build().UnPatch()
	defer mockey.Mock((*freezeTestScheduler).GetPendingTaskCount).Return(0).Build().UnPatch()
	defer mockey.Mock((*freezeTestScheduler).Enqueue).Return().Build().UnPatch()
	alloc := &noRawDataCreateIndexAllocator{}
	inspector := stats.NewStatsInspector(t.Context(), s.meta, s.statsTaskMeta, &freezeTestScheduler{}, alloc, nil, nil, nil)
	submit := func() error { return inspector.SubmitStatsTask(1, 1, indexpb.StatsSubJob_TextIndexJob, true, nil) }

	// A producer arriving between validation and the WAL acknowledgement must skip persistence.
	release, err := s.AcquireNoRawDataFreezeFence(t.Context(), 1)
	require.NoError(t, err)
	otherLeave, ok := s.meta.FreezeGate.EnterProducer(2)
	require.True(t, ok)
	otherLeave()
	require.NoError(t, submit())
	require.False(t, s.statsTaskMeta.HasStatsTask(1, indexpb.StatsSubJob_TextIndexJob))
	release() // The broadcast failed. The collection is still mutable.

	// Pause the next producer inside its critical section before it can insert the task.
	allocating := make(chan struct{})
	proceed := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(proceed) })
	defer mockey.Mock((*noRawDataCreateIndexAllocator).AllocID).To(func(*noRawDataCreateIndexAllocator, context.Context) (int64, error) {
		close(allocating)
		<-proceed
		return 123, nil
	}).Build().UnPatch()
	defer unblock()
	submitted := make(chan error, 1)
	go func() { submitted <- submit() }()
	select {
	case <-allocating:
	case <-time.After(5 * time.Second):
		t.Fatal("producer did not reach allocation")
	}
	fenced := make(chan error, 1)
	go func() {
		release, err := s.AcquireNoRawDataFreezeFence(t.Context(), 1)
		if release != nil {
			release()
		}
		fenced <- err
	}()
	require.Eventually(t, func() bool {
		leave, ok := s.meta.FreezeGate.EnterProducer(1)
		if ok {
			leave()
		}
		return !ok
	}, 5*time.Second, time.Millisecond)
	select {
	case err := <-fenced:
		t.Fatalf("freeze returned before insertion: %v", err)
	default:
	}
	unblock()
	require.NoError(t, <-submitted)
	require.ErrorIs(t, <-fenced, merr.ErrServiceNotReady)
	require.True(t, s.statsTaskMeta.HasStatsTask(1, indexpb.StatsSubJob_TextIndexJob))
	leave, ok := s.meta.FreezeGate.EnterProducer(1)
	require.True(t, ok)
	leave()
}

func TestValidateNoRawDataSegmentsReady_FrozenRefresh(t *testing.T) {
	paramtable.Init()
	s, im := noRawDataFreezeFixture(t)
	coll := s.meta.GetCollection(1)
	coll.Schema.Properties = append(coll.Schema.Properties, &commonpb.KeyValuePair{
		Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true",
	})
	coll.Schema.Fields = append(coll.Schema.Fields, &schemapb.FieldSchema{
		FieldID: 103, Name: "meta", DataType: schemapb.DataType_JSON, ExternalField: "meta",
	})
	s.meta.AddCollection(coll)
	seg := noRawDataSegment(1)
	seg.StorageVersion = storage.StorageV3
	seg.ManifestPath = "base/1"
	s.meta.Segments.SetSegment(1, seg)
	require.NoError(t, im.AddSegmentIndex(t.Context(), noRawDataFreezeBuild(1, 10, 101, commonpb.IndexState_Finished, "HNSW", true, false)))

	// On a frozen collection, JSON key stats are still required during frozen refresh when enabled globally.
	paramtable.Get().Save(paramtable.Get().CommonCfg.EnabledJSONKeyStats.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().CommonCfg.EnabledJSONKeyStats.Key)
	err := s.ValidateNoRawDataSegmentsReady(t.Context(), 1)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.ErrorContains(t, err, "json key stats")

	// Missing collection returns ErrCollectionNotFound so frozen refresh fails fast.
	err = s.ValidateNoRawDataSegmentsReady(t.Context(), 999)
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
}

func TestFrozenRefreshReadinessChecksCandidateGeneration(t *testing.T) {
	paramtable.Init()
	s, im := noRawDataFreezeFixture(t)
	ctx := t.Context()
	const jobID = 42
	kept, removed, added, unrelated := noRawDataSegment(1), noRawDataSegment(2), noRawDataSegment(3), noRawDataSegment(4)
	removed.PendingFrozenRefreshJobId = jobID
	added.PendingFrozenRefreshJobId, added.IsInvisible = jobID, true
	unrelated.IsInvisible = true
	for _, seg := range []*meta.SegmentInfo{kept, removed, added, unrelated} {
		s.meta.Segments.SetSegment(seg.GetID(), seg)
	}
	for _, seg := range []*meta.SegmentInfo{kept, added} {
		require.ErrorIs(t, s.ValidateNoRawDataRefreshReady(ctx, 1, jobID), merr.ErrServiceNotReady)
		require.NoError(t, im.AddSegmentIndex(ctx, noRawDataFreezeBuild(seg.GetID(), 10, 100+seg.GetID(), commonpb.IndexState_Finished, "HNSW", true, false)))
	}
	require.NoError(t, s.ValidateNoRawDataRefreshReady(ctx, 1, jobID))
	require.NoError(t, s.ValidateNoRawDataSegmentsReady(ctx, 1))
	im.Indexes[1][20] = &model.Index{CollectionID: 1, FieldID: 102, IndexID: 20, IndexName: "tag_idx", IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}}}
	require.NoError(t, im.AddSegmentIndex(ctx, noRawDataFreezeBuild(kept.GetID(), 20, 201, commonpb.IndexState_Finished, "INVERTED", true, false)))
	require.NoError(t, im.AddSegmentIndex(ctx, noRawDataFreezeBuild(added.GetID(), 20, 202, commonpb.IndexState_InProgress, "INVERTED", false, false)))
	require.ErrorIs(t, s.ValidateNoRawDataRefreshReady(ctx, 1, jobID), merr.ErrServiceNotReady)
	require.NoError(t, im.AddSegmentIndex(ctx, noRawDataFreezeBuild(added.GetID(), 20, 203, commonpb.IndexState_Failed, "INVERTED", false, false)))
	require.ErrorIs(t, s.ValidateNoRawDataRefreshReady(ctx, 1, jobID), merr.ErrIndexBuildFailed)
	require.NoError(t, im.AddSegmentIndex(ctx, noRawDataFreezeBuild(added.GetID(), 20, 204, commonpb.IndexState_Finished, "INVERTED", false, false)))
	require.NoError(t, s.ValidateNoRawDataRefreshReady(ctx, 1, jobID))
	require.NoError(t, im.AddSegmentIndex(ctx, noRawDataFreezeBuild(added.GetID(), 10, 303, commonpb.IndexState_Finished, "HNSW", false, false)))
	require.ErrorIs(t, s.ValidateNoRawDataRefreshReady(ctx, 1, jobID), merr.ErrDataIntegrity)
	require.NoError(t, im.AddSegmentIndex(ctx, noRawDataFreezeBuild(added.GetID(), 10, 304, commonpb.IndexState_Finished, "HNSW", true, false)))
	require.NoError(t, s.ValidateNoRawDataRefreshReady(ctx, 1, jobID))
	conflicting := unrelated.Clone()
	conflicting.PendingFrozenRefreshJobId = jobID + 1
	s.meta.Segments.SetSegment(conflicting.GetID(), conflicting)
	require.ErrorIs(t, s.ValidateNoRawDataRefreshReady(ctx, 1, jobID), merr.ErrDataIntegrity)
}

func TestFrozenRefreshExternalSourceResolverWiring(t *testing.T) {
	s, _ := noRawDataFreezeFixture(t)
	coll := s.meta.GetCollection(1)
	coll.Schema.ExternalSource = "s3://bucket/v1"
	coll.Schema.ExternalSpec = `{"format":"parquet","version":"1"}`
	coll.Schema.Properties = append(coll.Schema.Properties, &commonpb.KeyValuePair{
		Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true",
	})
	s.meta.AddCollection(coll)

	refreshMeta, err := externalrefresh.NewExternalCollectionRefreshMeta(t.Context(), s.meta.Catalog)
	require.NoError(t, err)
	s.initExternalCollectionInspector(nil)
	require.False(t, s.meta.HasActiveExternalRefresh(1))
	s.externalCollectionRefreshMeta = refreshMeta
	require.False(t, s.meta.HasActiveExternalRefresh(1))

	const jobID int64 = 55
	rotatedSpec := `{"format":"parquet","version":"rotated"}`
	require.NoError(t, refreshMeta.AddJob(&datapb.ExternalCollectionRefreshJob{
		JobId:          jobID,
		CollectionId:   1,
		ExternalSource: "s3://bucket/v1",
		ExternalSpec:   rotatedSpec,
		State:          indexpb.JobState_JobStateInProgress,
		StartTime:      time.Now().UnixMilli(),
	}))
	require.False(t, s.meta.HasActiveExternalRefresh(1))
	applied, err := refreshMeta.BeginFrozenRefreshPrepare(jobID)
	require.NoError(t, err)
	require.True(t, applied)
	require.True(t, s.meta.HasActiveExternalRefresh(1))

	kept := noRawDataSegment(1)
	removed := noRawDataSegment(2)
	removed.PendingFrozenRefreshJobId = jobID
	candidate := noRawDataSegment(3)
	candidate.IsInvisible = true
	candidate.PendingFrozenRefreshJobId = jobID

	// Preparing: builds are blocked and kept segments stay on published v1 schema.
	require.False(t, s.meta.FrozenRefreshBuildReady(1, coll.Schema))
	_, _, ok := s.meta.ResolveExternalSourceForBuild(candidate, coll.Schema)
	require.False(t, ok)
	src, spec, ok := s.meta.ResolveExternalSourceForBuild(kept, coll.Schema)
	require.True(t, ok)
	require.Equal(t, "s3://bucket/v1", src)
	require.Equal(t, `{"format":"parquet","version":"1"}`, spec)

	// Waiting: candidate and kept segments resolve rotated spec while schema remains v1;
	// superseded segments (R) are outside K+N and stay on v1.
	applied, err = refreshMeta.MarkFrozenRefreshWaiting(jobID)
	require.NoError(t, err)
	require.True(t, applied)
	require.True(t, s.meta.HasActiveExternalRefresh(1))
	require.True(t, s.meta.FrozenRefreshBuildReady(1, coll.Schema))

	src, spec, ok = s.meta.ResolveExternalSourceForBuild(candidate, coll.Schema)
	require.True(t, ok)
	require.Equal(t, "s3://bucket/v1", src)
	require.Equal(t, rotatedSpec, spec)

	src, spec, ok = s.meta.ResolveExternalSourceForBuild(kept, coll.Schema)
	require.True(t, ok)
	require.Equal(t, "s3://bucket/v1", src)
	require.Equal(t, rotatedSpec, spec)

	src, spec, ok = s.meta.ResolveExternalSourceForBuild(removed, coll.Schema)
	require.True(t, ok)
	require.Equal(t, "s3://bucket/v1", src)
	require.Equal(t, `{"format":"parquet","version":"1"}`, spec)

	// Aborting: builds stop immediately and collection schema is still v1.
	applied, err = refreshMeta.BeginFrozenRefreshAbort(jobID, "build failed")
	require.NoError(t, err)
	require.True(t, applied)
	require.False(t, s.meta.FrozenRefreshBuildReady(1, coll.Schema))
	_, _, ok = s.meta.ResolveExternalSourceForBuild(candidate, coll.Schema)
	require.False(t, ok)
	src, spec, ok = s.meta.ResolveExternalSourceForBuild(kept, coll.Schema)
	require.True(t, ok)
	require.Equal(t, "s3://bucket/v1", src)
	require.Equal(t, `{"format":"parquet","version":"1"}`, spec)
	require.Equal(t, `{"format":"parquet","version":"1"}`, coll.Schema.GetExternalSpec())
}
