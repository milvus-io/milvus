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

package segments

import (
	"context"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func textEstimateSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "body", DataType: schemapb.DataType_VarChar},
		{FieldID: 102, Name: "other", DataType: schemapb.DataType_VarChar},
	}}
}

func textEstimateManifest(t *testing.T, ids ...int64) (*packed.LoadManifest, *querypb.SegmentLoadInfo, *indexpb.StorageConfig) {
	t.Helper()
	dir := t.TempDir()
	stats := make(map[int64]*datapb.TextIndexStats)
	for _, id := range ids {
		stats[id] = &datapb.TextIndexStats{
			FieldID: id, BuildID: 90, Version: 2, MemorySize: 300, LogSize: 400,
			Files: []string{filepath.Join(dir, "_stats", "text_index."+strconv.FormatInt(id, 10), "milvus_packed_inverted_index.v3")},
		}
	}
	entries := packed.TextIndexStatEntries(stats, 3)
	// A non-text entry also allows committing a manifest with no text index.
	entries = append(entries, packed.StatEntry{Key: "bloom_filter.100", Files: []string{filepath.Join(dir, "pk")}})
	return finalEstimateManifest(t, dir, entries)
}

func finalEstimateManifest(t *testing.T, dir string, entries []packed.StatEntry) (*packed.LoadManifest, *querypb.SegmentLoadInfo, *indexpb.StorageConfig) {
	t.Helper()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	pointer, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(dir, packed.ManifestEarliest), config, &packed.ManifestUpdates{Stats: entries})
	require.NoError(t, err)
	manifest, err := packed.OpenLoadManifest(t.Context(), pointer, config)
	require.NoError(t, err)
	t.Cleanup(manifest.Close)
	return manifest, &querypb.SegmentLoadInfo{
		SegmentID: 7, CollectionID: 1, PartitionID: 2, NumOfRows: 512,
		StorageVersion: storage.StorageV3, ManifestPath: pointer, Level: datapb.SegmentLevel_L1,
	}, config
}

func TestPrepareFinalEstimateInputPKStats(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.CommonCfg.BloomFilterEnabled.Key, "true"))
	t.Cleanup(func() { params.Reset(params.CommonCfg.BloomFilterEnabled.Key) })
	for _, tc := range []struct {
		name, size string
		files      []string
		want       int64
	}{
		{"individual", "700", []string{"42", "43"}, 700},
		{"compound", "500", []string{"42", "43", "1"}, 500},
		{"no files", "500", nil, 0},
		{"unknown size", "", []string{"1"}, 0},
		{"invalid size", "invalid", []string{"1"}, 0},
		{"negative size", "-1", []string{"1"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			paths := make([]string, 0, len(tc.files))
			for _, file := range tc.files {
				paths = append(paths, filepath.Join(dir, "_stats", "bloom_filter.100", file))
			}
			manifest, info, _ := finalEstimateManifest(t, dir, []packed.StatEntry{
				{Key: "bloom_filter.100", Files: paths, Metadata: map[string]string{"memory_size": tc.size}},
				{Key: "bloom_filter.999", Files: []string{filepath.Join(dir, "other")}, Metadata: map[string]string{"memory_size": "9000"}},
				{Key: "bm25.101", Files: []string{filepath.Join(dir, "bm25")}, Metadata: map[string]string{"memory_size": "8000"}},
			})
			info.Stats = &datapb.Statistics{StatsBinlogSize: 50000}
			info.Statslogs = []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 10000, LogPath: "stale"}}}}
			original := proto.Clone(info)
			// PK metadata belongs to the base even when no user fields are preloaded.
			collection := NewCollectionWithoutSegcoreForTest(1, textEstimateSchema()).WithLoadScope(nil, nil)
			attempts := packed.HoldManifestFFIForTest(t)
			prepared, err := prepareFinalEstimateInput(packed.WithLoadManifest(t.Context(), manifest), collection, info)
			require.NoError(t, err)
			require.Zero(t, attempts())
			if tc.want == 0 {
				require.Empty(t, prepared.GetStatslogs())
			} else {
				require.Len(t, prepared.GetStatslogs(), 1)
				stats := prepared.GetStatslogs()[0]
				require.EqualValues(t, 100, stats.GetFieldID())
				require.Len(t, stats.GetBinlogs(), 1, "count selected PK metadata once")
				require.Equal(t, tc.want, stats.GetBinlogs()[0].GetMemorySize())
				require.Empty(t, stats.GetBinlogs()[0].GetLogPath())
				stats.Binlogs[0].MemorySize = 1
				_, size := manifest.BloomFilterMetadata(100)
				require.Equal(t, tc.want, size)
			}
			require.True(t, proto.Equal(original, info), "shared snapshot was mutated")
		})
	}
}

func TestManifestPKFinalEstimateSurvivesFinalization(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	t.Cleanup(func() {
		params.Reset(params.CommonCfg.BloomFilterEnabled.Key)
		params.Reset(params.QueryNodeCfg.TieredLazyBloomFilterEnabled.Key)
		params.Reset(params.QueryNodeCfg.TieredEvictionEnabled.Key)
		params.Reset(params.QueryNodeCfg.TieredEvictableMemoryCacheRatio.Key)
	})
	for _, tc := range []struct {
		name, enabled, lazy, eviction string
		want                          uint64
	}{
		{"disabled", "false", "false", "false", 0},
		{"disabled lazy", "false", "true", "false", 0},
		{"eager", "true", "false", "false", 700},
		{"lazy", "true", "true", "false", 700},
		{"eager tiered", "true", "false", "true", 700},
		{"lazy tiered", "true", "true", "true", 700},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, params.Save(params.CommonCfg.BloomFilterEnabled.Key, tc.enabled))
			require.NoError(t, params.Save(params.QueryNodeCfg.TieredLazyBloomFilterEnabled.Key, tc.lazy))
			require.NoError(t, params.Save(params.QueryNodeCfg.TieredEvictionEnabled.Key, tc.eviction))
			require.NoError(t, params.Save(params.QueryNodeCfg.TieredEvictableMemoryCacheRatio.Key, "0"))
			dir := t.TempDir()
			manifest, info, _ := finalEstimateManifest(t, dir, []packed.StatEntry{packed.FieldBinlogStatEntry("bloom_filter", 100, &datapb.FieldBinlog{
				Binlogs: []*datapb.Binlog{{LogPath: filepath.Join(dir, "_stats", "bloom_filter.100", "1"), MemorySize: 700}},
			})})
			schema := textEstimateSchema()
			collection := NewCollectionWithoutSegcoreForTest(1, schema)
			control, err := loadresource.EstimateSegmentFinalResource(t.Context(), schema, info, loadresource.DefaultSegmentFinalEstimateOptions(), nil)
			require.NoError(t, err)
			local := &LocalSegment{baseSegment: newTestBaseSegment(7, 2)}
			local.collection, local.segmentType = collection, SegmentTypeSealed
			local.loadInfo.Store(info)
			require.NoError(t, FinalizeLoad(packed.WithLoadManifest(t.Context(), manifest), local))
			manifest.Close()
			require.Empty(t, local.LoadInfo().GetStatslogs())
			require.NoError(t, local.DetachPreparingCollection())
			usage := local.ResourceUsageEstimate()
			require.Equal(t, control.MemoryBytes+tc.want, usage.MemorySize)
			require.Equal(t, control.DiskBytes, usage.DiskSize)
			require.Empty(t, info.GetStatslogs())
		})
	}
}

func TestFinalizeLoadKeepsEstimateStatsOutOfLoadingMetadata(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.CommonCfg.BloomFilterEnabled.Key, "true"))
	t.Cleanup(func() { params.Reset(params.CommonCfg.BloomFilterEnabled.Key) })
	dir := t.TempDir()
	entries := packed.TextIndexStatEntries(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: 300, Files: []string{filepath.Join(dir, "text.v3")}},
	}, 3)
	entries = append(entries, packed.FieldBinlogStatEntry("bloom_filter", 100, &datapb.FieldBinlog{
		Binlogs: []*datapb.Binlog{{LogPath: filepath.Join(dir, "pk"), MemorySize: 700}},
	}))
	manifest, info, _ := finalEstimateManifest(t, dir, entries)
	ctx := packed.WithLoadManifest(t.Context(), manifest)
	collection := NewCollectionWithoutSegcoreForTest(1, textEstimateSchema())
	local := &LocalSegment{baseSegment: newTestBaseSegment(7, 2)}
	local.collection, local.segmentType = collection, SegmentTypeSealed
	local.loadInfo.Store(info)
	original := proto.Clone(info)
	var estimate func(context.Context, *schemapb.CollectionSchema, *querypb.SegmentLoadInfo, resourceEstimateFactor) (*ResourceUsage, error)
	patch := mockey.Mock(estimateLogicalResourceUsageOfSegment).Origin(&estimate).To(func(actualCtx context.Context, schema *schemapb.CollectionSchema, input *querypb.SegmentLoadInfo, factor resourceEstimateFactor) (*ResourceUsage, error) {
		require.Same(t, ctx, actualCtx)
		require.NotSame(t, info, input)
		require.EqualValues(t, 700, input.GetStatslogs()[0].GetBinlogs()[0].GetMemorySize())
		require.EqualValues(t, 300, input.GetTextStatsLogs()[101].GetMemorySize())
		require.Same(t, info, local.LoadInfo(), "estimate-only input must never be installed on the segment")
		require.Zero(t, calculateSegmentMemorySize(local.LoadInfo()), "loaded-binlog accounting must not see final-estimate stats")
		return estimate(actualCtx, schema, input, factor)
	}).Build()
	defer patch.UnPatch()
	require.NoError(t, FinalizeLoad(ctx, local))
	require.Equal(t, 1, patch.Times())
	require.True(t, proto.Equal(original, info))
	require.Empty(t, local.LoadInfo().GetStatslogs())
	require.Empty(t, local.LoadInfo().GetTextStatsLogs())
	require.NotNil(t, local.resourceUsageCache.Load())
}

func TestFinalizeLoadFailurePreservesMetadata(t *testing.T) {
	paramtable.Init()
	for _, failure := range []string{"missing manifest", "canceled", "estimator"} {
		t.Run(failure, func(t *testing.T) {
			manifest, info, _ := textEstimateManifest(t, 101)
			ctx := packed.WithLoadManifest(t.Context(), manifest)
			var want error = merr.ErrServiceInternal
			switch failure {
			case "missing manifest":
				ctx = t.Context()
			case "canceled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
				want = context.Canceled
			case "estimator":
				want = merr.ErrServiceResourceInsufficient
				patch := mockey.Mock(estimateLogicalResourceUsageOfSegment).Return(nil, want).Build()
				defer patch.UnPatch()
			}
			collection := NewCollectionWithoutSegcoreForTest(1, textEstimateSchema())
			local := &LocalSegment{baseSegment: newTestBaseSegment(7, 2)}
			local.collection, local.segmentType = collection, SegmentTypeSealed
			local.loadInfo.Store(info)
			original := proto.Clone(info)
			require.ErrorIs(t, FinalizeLoad(ctx, local), want)
			require.Same(t, info, local.LoadInfo())
			require.True(t, proto.Equal(original, info))
			require.Nil(t, local.resourceUsageCache.Load())
			require.Same(t, collection, local.GetCollection())
		})
	}
}

func TestPrepareFinalEstimateInputScopeAndOwnership(t *testing.T) {
	manifest, info, _ := textEstimateManifest(t, 101, 102, 999)
	ctx := packed.WithLoadManifest(t.Context(), manifest)
	owner := NewCollectionWithoutSegcoreForTest(1, textEstimateSchema())
	// A stale explicit entry must not override this manifest or survive in it.
	info.TextStatsLogs = map[int64]*datapb.TextIndexStats{101: {MemorySize: 9999}, 888: {MemorySize: 8000}}
	original := proto.Clone(info)
	for _, tc := range []struct {
		name       string
		collection *Collection
		want       []int64
	}{
		{"legacy scope", owner, []int64{101, 102}},
		{"required without preload", owner.WithLoadScope(nil, []int64{100, 101}, nil), []int64{101}},
		{"other view", owner.WithLoadScope(nil, []int64{100, 102}), []int64{102}},
		{"explicit empty", owner.WithLoadScope(nil, nil), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prepared, err := prepareFinalEstimateInput(ctx, tc.collection, info)
			require.NoError(t, err)
			require.NotSame(t, info, prepared)
			require.Len(t, prepared.GetTextStatsLogs(), len(tc.want))
			for _, id := range tc.want {
				stats := prepared.GetTextStatsLogs()[id]
				require.NotNil(t, stats)
				require.EqualValues(t, 300, stats.GetMemorySize())
				require.EqualValues(t, 400, stats.GetLogSize())
				require.EqualValues(t, 90, stats.GetBuildID())
				require.EqualValues(t, 3, stats.GetCurrentScalarIndexVersion())
				require.Empty(t, stats.GetFiles(), "final accounting must not retain file paths")
				stats.MemorySize = 1 // another View must still resolve the original sizes
			}
			require.True(t, proto.Equal(original, info), "shared snapshot was mutated")
		})
	}
}

func TestPrepareFinalEstimateInputStructTextEligibility(t *testing.T) {
	manifest, info, _ := textEstimateManifest(t, 201, 202)
	schema := textEstimateSchema()
	schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{FieldID: 200, Name: "reviews", Fields: []*schemapb.FieldSchema{
		{
			FieldID: 201, Name: "reviews[enabled]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.ArrayTextMatchKey, Value: "true"}, {Key: common.EnableAnalyzerKey, Value: "true"}, {Key: common.EnableMatchKey, Value: "true"}},
		},
		{
			FieldID: 202, Name: "reviews[disabled]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.EnableMatchKey, Value: "true"}},
		},
	}}}
	collection := NewCollectionWithoutSegcoreForTest(1, schema).WithLoadScope(nil, []int64{100, 201, 202})
	prepared, err := prepareFinalEstimateInput(packed.WithLoadManifest(t.Context(), manifest), collection, info)
	require.NoError(t, err)
	require.Len(t, prepared.GetTextStatsLogs(), 1)
	require.Contains(t, prepared.GetTextStatsLogs(), int64(201))
}

func TestPrepareFinalEstimateInputRevisionAndFailures(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.CommonCfg.BloomFilterEnabled.Key, "true"))
	t.Cleanup(func() { params.Reset(params.CommonCfg.BloomFilterEnabled.Key) })
	manifest, info, config := textEstimateManifest(t, 101)
	collection := NewCollectionWithoutSegcoreForTest(1, textEstimateSchema()).WithLoadScope(nil, []int64{100, 101})
	entries := packed.TextIndexStatEntries(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, BuildID: 91, Version: 3, MemorySize: 900, LogSize: 800, Files: []string{filepath.Join(config.RootPath, "next.v3")}},
	}, 3)
	entries = append(entries, packed.FieldBinlogStatEntry("bloom_filter", 100, &datapb.FieldBinlog{
		Binlogs: []*datapb.Binlog{{LogPath: filepath.Join(config.RootPath, "_stats", "bloom_filter.100", "1"), MemorySize: 700}},
	}))
	nextPath, err := packed.CommitManifestUpdates(info.GetManifestPath(), config, &packed.ManifestUpdates{Stats: entries})
	require.NoError(t, err)
	nextManifest, err := packed.OpenLoadManifest(t.Context(), nextPath, config)
	require.NoError(t, err)
	defer nextManifest.Close()
	nextInfo := proto.Clone(info).(*querypb.SegmentLoadInfo)
	nextInfo.ManifestPath = nextPath
	// Missing/mismatched/closed handles must not trigger a new manifest read.
	attempts := packed.HoldManifestFFIForTest(t)
	first, err := prepareFinalEstimateInput(packed.WithLoadManifest(t.Context(), manifest), collection, info)
	require.NoError(t, err)
	require.EqualValues(t, 300, first.GetTextStatsLogs()[101].GetMemorySize(), "must not read latest revision")
	require.Empty(t, first.GetStatslogs())
	next, err := prepareFinalEstimateInput(packed.WithLoadManifest(t.Context(), nextManifest), collection, nextInfo)
	require.NoError(t, err)
	require.EqualValues(t, 900, next.GetTextStatsLogs()[101].GetMemorySize())
	require.Len(t, next.GetStatslogs(), 1)
	require.EqualValues(t, 700, next.GetStatslogs()[0].GetBinlogs()[0].GetMemorySize())
	for _, ctx := range []context.Context{t.Context(), packed.WithLoadManifest(t.Context(), manifest)} {
		prepared, err := prepareFinalEstimateInput(ctx, collection, nextInfo)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.Nil(t, prepared)
	}
	canceled, cancel := context.WithCancel(packed.WithLoadManifest(t.Context(), manifest))
	cancel()
	prepared, err := prepareFinalEstimateInput(canceled, collection, info)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, prepared)
	manifest.Close()
	prepared, err = prepareFinalEstimateInput(packed.WithLoadManifest(t.Context(), manifest), collection, info)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Nil(t, prepared)
	require.EqualValues(t, 300, first.GetTextStatsLogs()[101].GetMemorySize(), "owned sizes survive manifest close")
	require.Zero(t, attempts(), "preparation must only use the pinned revision")
}

func TestPrepareFinalEstimateInputEmptyAndLegacy(t *testing.T) {
	manifest, info, _ := textEstimateManifest(t)
	collection := NewCollectionWithoutSegcoreForTest(1, textEstimateSchema())
	info.TextStatsLogs = map[int64]*datapb.TextIndexStats{101: {MemorySize: 99}}
	prepared, err := prepareFinalEstimateInput(packed.WithLoadManifest(t.Context(), manifest), collection, info)
	require.NoError(t, err)
	require.Empty(t, prepared.GetTextStatsLogs(), "valid manifest without text must replace stale explicit entries")
	require.Len(t, info.GetTextStatsLogs(), 1)
	for _, tc := range []string{"legacy", "L0", "external"} {
		t.Run(tc, func(t *testing.T) {
			input := proto.Clone(info).(*querypb.SegmentLoadInfo)
			schema := textEstimateSchema()
			switch tc {
			case "legacy":
				input.StorageVersion, input.ManifestPath = storage.StorageV2, ""
			case "L0":
				input.Level = datapb.SegmentLevel_L0
			case "external":
				schema.Fields[1].ExternalField = "body"
			}
			prepared, err := prepareFinalEstimateInput(t.Context(), NewCollectionWithoutSegcoreForTest(1, schema), input)
			require.NoError(t, err)
			require.Same(t, input, prepared)
			require.EqualValues(t, 99, prepared.GetTextStatsLogs()[101].GetMemorySize())
		})
	}
}

func TestManifestTextFinalEstimateSurvivesFinalization(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.QueryNodeCfg.TieredEvictionEnabled.Key, "false"))
	require.NoError(t, params.Save(params.QueryNodeCfg.TextIndexExpansionFactor.Key, "1"))
	t.Cleanup(func() {
		params.Reset(params.QueryNodeCfg.TieredEvictionEnabled.Key)
		params.Reset(params.QueryNodeCfg.TextIndexExpansionFactor.Key)
		params.Reset(params.QueryNodeCfg.MmapScalarField.Key)
	})
	for _, tc := range []struct {
		name, field, collection, global string
		mmap                            bool
	}{
		{"field on global off", "true", "", "false", true},
		{"field off global on", "false", "", "true", false},
		{"field overrides collection on", "false", "true", "true", false},
		{"field overrides collection off", "true", "false", "false", true},
		{"collection on", "", "true", "false", true},
		{"collection off", "", "false", "true", false},
		{"global on", "", "", "true", true},
		{"global off", "", "", "false", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, params.Save(params.QueryNodeCfg.MmapScalarField.Key, tc.global))
			manifest, info, _ := textEstimateManifest(t, 101)
			schema := textEstimateSchema()
			if tc.field != "" {
				schema.Fields[1].TypeParams = []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: tc.field}}
			}
			if tc.collection != "" {
				schema.Properties = []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: tc.collection}}
			}
			collection := NewCollectionWithoutSegcoreForTest(1, schema).WithLoadScope(nil, []int64{100, 101})
			control, err := loadresource.EstimateSegmentFinalResource(t.Context(), schema, info, loadresource.DefaultSegmentFinalEstimateOptions(), nil)
			require.NoError(t, err)
			local := &LocalSegment{baseSegment: newTestBaseSegment(7, 2)}
			local.collection, local.segmentType = collection, SegmentTypeSealed
			local.loadInfo.Store(info)
			require.NoError(t, FinalizeLoad(packed.WithLoadManifest(t.Context(), manifest), local))
			manifest.Close()
			require.NotNil(t, local.resourceUsageCache.Load())
			require.Empty(t, local.LoadInfo().GetTextStatsLogs())
			require.NoError(t, local.DetachPreparingCollection())
			require.Nil(t, local.GetCollection())
			usage := local.ResourceUsageEstimate()
			memory, disk := control.MemoryBytes+64, control.DiskBytes
			if tc.mmap {
				disk += 400 // mmap must also cover the larger encoded size
			} else {
				memory += 300
			}
			require.Equal(t, memory, usage.MemorySize)
			require.Equal(t, disk, usage.DiskSize)
			require.Empty(t, info.GetTextStatsLogs(), "the V3 wire snapshot remains unchanged")
		})
	}
}
