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
	"fmt"
	"io"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/segments/state"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestNoRawDataPrepareSegmentLoadInfoPreservesActualIndexType(t *testing.T) {
	defer mockey.Mock(mockey.GetMethod(vecindexmgr.GetVecIndexMgrInstance(), "GetFeature")).
		When(func(typ string) bool { return typ == "CARDINAL_TIERED" }).
		Return(uint64(0), true).Build().UnPatch()

	for _, tc := range []struct {
		name, mode, actual, prepare, adapt, duplicate, want string
		invalid                                             bool
	}{
		{name: "unchanged", mode: "true", actual: "HNSW", want: "HNSW"},
		{name: "registered plugin", mode: "true", actual: "CARDINAL_TIERED", want: "CARDINAL_TIERED"},
		{name: "binary IVF", mode: "true", actual: "BIN_IVF_FLAT", want: "BIN_IVF_FLAT"},
		{name: "unknown", mode: "true", actual: "UNKNOWN_ANN", invalid: true},
		{name: "gpu brute force", mode: "true", actual: "GPU_BRUTE_FORCE", invalid: true},
		{name: "scann", mode: "true", actual: "SCANN", want: "SCANN"},
		{name: "same override", mode: "true", actual: "HNSW", prepare: `{"index_type":"HNSW"}`, want: "HNSW"},
		{name: "unsupported artifact", mode: "true", actual: "FLAT", invalid: true},
		{name: "unsupported bin_flat", mode: "true", actual: "BIN_FLAT", invalid: true},
		{name: "unsupported interim", mode: "true", actual: "SCANN_DVR", invalid: true},
		{name: "missing artifact type", mode: "true", invalid: true},
		{name: "conflicting duplicate", mode: "true", actual: "HNSW", duplicate: "IVF_FLAT", invalid: true},
		{name: "prepare rewrites admitted type", mode: "true", actual: "HNSW", prepare: `{"index_type":"IVF_FLAT"}`, invalid: true},
		{name: "adapt rewrites admitted type", mode: "true", actual: "HNSW", adapt: `{"index_type":"IVF_FLAT"}`, invalid: true},
		{name: "ordinary override", mode: "false", actual: "HNSW", prepare: `{"index_type":"IVF_FLAT"}`, want: "IVF_FLAT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := &paramtable.ComponentParam{}
			params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil)))
			defer mockey.Mock(paramtable.Get).Return(params).Build().UnPatch()
			require.NoError(t, params.Save(params.AutoIndexConfig.Enable.Key, "true"))
			for key, value := range map[string]string{params.AutoIndexConfig.PrepareParams.Key: tc.prepare, params.AutoIndexConfig.LoadAdaptParams.Key: tc.adapt} {
				if value == "" {
					value = "{}"
				}
				require.NoError(t, params.Save(key, value))
			}
			schema := &schemapb.CollectionSchema{
				Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: tc.mode}},
				Fields:     []*schemapb.FieldSchema{{FieldID: 100, Name: "vector", DataType: schemapb.DataType_FloatVector}},
			}
			info := &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{{
				FieldID: 100, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: tc.actual}},
			}}}
			if tc.duplicate != "" {
				info.IndexInfos[0].IndexParams = append(info.IndexInfos[0].IndexParams, &commonpb.KeyValuePair{Key: common.IndexTypeKey, Value: tc.duplicate})
			}
			original := proto.Clone(info)
			prepared, err := prepareSegmentLoadInfo(info, schema)
			if typeutil.IsExternalCollectionNoRawDataMode(schema) {
				require.True(t, proto.Equal(info, original), "no-raw-data retries need the original persisted parameters")
			}
			if tc.invalid {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.Nil(t, prepared)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.want, common.GetIndexType(prepared.GetIndexInfos()[0].GetIndexParams()))
			}
		})
	}
}

func TestNoRawDataSegmentANNIndexes(t *testing.T) {
	const fieldID = 101
	schema := &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}},
		Fields:     []*schemapb.FieldSchema{{FieldID: fieldID, Name: "vec", ExternalField: "vec", DataType: schemapb.DataType_FloatVector}},
	}
	ann := &segcorepb.FieldIndexMeta{FieldID: fieldID, IndexId: 10, IndexParams: common.NewKeyValuePairs(map[string]string{common.IndexTypeKey: "HNSW"})}
	override := typeutil.Clone(ann)
	override.IndexParams = append(override.IndexParams, &commonpb.KeyValuePair{Key: paramtable.OverrideIndexTypeKey, Value: "FLAT"})
	conflict := typeutil.Clone(ann)
	conflict.TypeParams = common.NewKeyValuePairs(map[string]string{common.IndexTypeKey: "FLAT"})
	second := typeutil.Clone(ann)
	second.IndexId = 11
	files := &querypb.FieldIndexInfo{FieldID: fieldID, IndexID: 10, IndexFilePaths: []string{"ann.idx"}, IndexParams: ann.IndexParams}
	unsupported := typeutil.Clone(files)
	unsupported.IndexParams = common.NewKeyValuePairs(map[string]string{common.IndexTypeKey: "FLAT"})
	for _, tc := range []struct {
		name     string
		rows     int64
		defs     []*segcorepb.FieldIndexMeta
		artifact *querypb.FieldIndexInfo
		want     error
	}{
		{"complete", 1, []*segcorepb.FieldIndexMeta{ann}, files, nil},
		{"zero rows", 0, []*segcorepb.FieldIndexMeta{ann}, files, merr.ErrDataIntegrity},
		{"missing definition", 1, nil, files, merr.ErrDataIntegrity},
		{"empty index type", 1, []*segcorepb.FieldIndexMeta{{FieldID: fieldID}}, files, merr.ErrDataIntegrity},
		{"unsupported artifact", 1, []*segcorepb.FieldIndexMeta{ann}, unsupported, merr.ErrDataIntegrity},
		{"unsupported override", 1, []*segcorepb.FieldIndexMeta{override}, files, merr.ErrDataIntegrity},
		{"conflicting type params", 1, []*segcorepb.FieldIndexMeta{conflict}, files, merr.ErrDataIntegrity},
		{"another definition missing artifact", 1, []*segcorepb.FieldIndexMeta{ann, second}, files, merr.ErrServiceNotReady},
		{"empty files", 1, []*segcorepb.FieldIndexMeta{ann}, &querypb.FieldIndexInfo{FieldID: fieldID, IndexID: 10}, merr.ErrServiceNotReady},
		{"wrong field", 1, []*segcorepb.FieldIndexMeta{ann}, &querypb.FieldIndexInfo{FieldID: 102, IndexID: 10, IndexFilePaths: []string{"other.idx"}}, merr.ErrServiceNotReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &querypb.SegmentLoadInfo{NumOfRows: tc.rows, IndexInfos: []*querypb.FieldIndexInfo{tc.artifact}}
			require.ErrorIs(t, validateNoRawDataSegmentLoadInfo(schema, &segcorepb.CollectionIndexMeta{IndexMetas: tc.defs}, info), tc.want)
		})
	}
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 102, DataType: schemapb.DataType_FloatVector})
	meta := &segcorepb.CollectionIndexMeta{IndexMetas: []*segcorepb.FieldIndexMeta{ann}}
	info := &querypb.SegmentLoadInfo{NumOfRows: 1, IndexInfos: []*querypb.FieldIndexInfo{files}}
	require.ErrorIs(t, validateNoRawDataSegmentLoadInfo(schema, meta, info), merr.ErrDataIntegrity)
}

func TestNoRawDataSegmentTTLIndex(t *testing.T) {
	const fieldID = 102
	ttl := &segcorepb.FieldIndexMeta{FieldID: fieldID, IndexId: 11, IndexParams: common.NewKeyValuePairs(map[string]string{common.IndexTypeKey: "STL_SORT"})}
	hidden := typeutil.Clone(ttl)
	hidden.IndexParams = append(hidden.IndexParams, &commonpb.KeyValuePair{Key: common.IndexVisibleKey, Value: "false"})
	other := typeutil.Clone(ttl)
	other.IndexId = 12
	other.IndexParams = common.NewKeyValuePairs(map[string]string{common.IndexTypeKey: "INVERTED"})
	for _, tc := range []struct {
		name       string
		ttlField   string
		fieldType  schemapb.DataType
		defs       []*segcorepb.FieldIndexMeta
		artifactID int64
		want       error
	}{
		{"missing field", "unknown", schemapb.DataType_Timestamptz, nil, 0, merr.ErrDataIntegrity},
		{"wrong field type", "expires", schemapb.DataType_Int64, []*segcorepb.FieldIndexMeta{ttl}, 11, merr.ErrDataIntegrity},
		{"missing definition", "expires", schemapb.DataType_Timestamptz, nil, 11, merr.ErrDataIntegrity},
		{"wrong definition", "expires", schemapb.DataType_Timestamptz, []*segcorepb.FieldIndexMeta{other}, 12, merr.ErrDataIntegrity},
		{"invisible definition", "expires", schemapb.DataType_Timestamptz, []*segcorepb.FieldIndexMeta{hidden}, 11, merr.ErrDataIntegrity},
		{"empty files", "expires", schemapb.DataType_Timestamptz, []*segcorepb.FieldIndexMeta{ttl}, 0, merr.ErrServiceNotReady},
		{"wrong artifact", "expires", schemapb.DataType_Timestamptz, []*segcorepb.FieldIndexMeta{other, ttl}, 12, merr.ErrServiceNotReady},
		{"ready", "expires", schemapb.DataType_Timestamptz, []*segcorepb.FieldIndexMeta{other, ttl}, 11, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := &schemapb.CollectionSchema{
				Properties: common.NewKeyValuePairs(map[string]string{common.ExternalCollectionNoRawDataModeKey: "true", common.CollectionTTLFieldKey: tc.ttlField}),
				Fields:     []*schemapb.FieldSchema{{FieldID: fieldID, Name: "expires", DataType: tc.fieldType}},
			}
			index := &querypb.FieldIndexInfo{FieldID: fieldID, IndexID: 11}
			if tc.artifactID != 0 {
				index.IndexID = tc.artifactID
				index.IndexFilePaths = []string{"ttl.idx"}
			}
			info := &querypb.SegmentLoadInfo{NumOfRows: 1, IndexInfos: []*querypb.FieldIndexInfo{index}}
			require.ErrorIs(t, validateNoRawDataSegmentLoadInfo(schema, &segcorepb.CollectionIndexMeta{IndexMetas: tc.defs}, info), tc.want)
		})
	}
}

func TestNoRawDataSegmentTextStats(t *testing.T) {
	const fieldID = 103
	schema := &schemapb.CollectionSchema{
		Properties: common.NewKeyValuePairs(map[string]string{common.ExternalCollectionNoRawDataModeKey: "true"}),
		Fields:     []*schemapb.FieldSchema{{FieldID: fieldID, Name: "body", DataType: schemapb.DataType_VarChar, TypeParams: common.NewKeyValuePairs(map[string]string{common.EnableMatchKey: "true"})}},
	}
	for _, tc := range []struct {
		name     string
		version  int64
		manifest string
		stats    map[int64]*datapb.TextIndexStats
		want     error
	}{
		{"missing V2 stats", storage.StorageV2, "", nil, merr.ErrServiceNotReady},
		{"empty V2 files", storage.StorageV2, "", map[int64]*datapb.TextIndexStats{fieldID: {}}, merr.ErrServiceNotReady},
		{"complete V2", storage.StorageV2, "", map[int64]*datapb.TextIndexStats{fieldID: {Files: []string{"text.idx"}}}, nil},
		{"V3 manifest supplies stats", storage.StorageV3, "manifest", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &querypb.SegmentLoadInfo{NumOfRows: 1, StorageVersion: tc.version, ManifestPath: tc.manifest, TextStatsLogs: tc.stats}
			require.ErrorIs(t, validateNoRawDataSegmentLoadInfo(schema, nil, info), tc.want)
		})
	}
}

func TestNoRawDataFullLoadAndReopenWithUpdatedMetadata(t *testing.T) {
	paramtable.Init()
	const fieldID = 101
	schema := &schemapb.CollectionSchema{
		Properties: common.NewKeyValuePairs(map[string]string{common.ExternalCollectionNoRawDataModeKey: "true"}),
		Fields:     []*schemapb.FieldSchema{{FieldID: fieldID, Name: "vec", ExternalField: "vec", DataType: schemapb.DataType_FloatVector}},
	}
	old := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 3, NumOfRows: 4}
	segment := newReopenTestSegment(schema, old)
	segment.collection.ccollection = &segcore.CCollection{}
	params := common.NewKeyValuePairs(map[string]string{common.IndexTypeKey: "HNSW"})
	indexMeta := &segcorepb.CollectionIndexMeta{IndexMetas: []*segcorepb.FieldIndexMeta{{FieldID: fieldID, IndexId: 10, IndexParams: params}}}
	defer mockey.Mock((*segcore.CCollection).IndexMeta).Return(indexMeta).Build().UnPatch()
	manager := NewManager()
	manager.Collection.(*collectionManager).collections[1] = segment.collection
	loader := &segmentLoader{manager: manager, loadingSegments: typeutil.NewConcurrentMap[int64, *loadResult]()}
	info := typeutil.Clone(old)
	_, err := loader.Load(t.Context(), 1, SegmentTypeSealed, 0, info)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.ErrorIs(t, loader.LoadSegment(t.Context(), segment, info), merr.ErrServiceNotReady)
	require.ErrorIs(t, loader.ReopenSegments(t.Context(), []*querypb.SegmentLoadInfo{info}), merr.ErrServiceNotReady)
	require.ErrorIs(t, segment.LoadFieldData(t.Context(), fieldID, info.NumOfRows, nil), merr.ErrOperationNotSupported)
	require.ErrorIs(t, segment.Reopen(t.Context(), info), merr.ErrServiceNotReady)
	require.Same(t, old, segment.LoadInfo())

	info.IndexInfos = []*querypb.FieldIndexInfo{{FieldID: fieldID, IndexID: 10, IndexParams: params, IndexFilePaths: []string{"old.idx"}}}
	var nativeErr error
	var attempted []string
	defer mockey.Mock((*reopenTestCore).Reopen).To(func(_ *reopenTestCore, _ context.Context, req *segcore.ReopenRequest) error {
		attempted = append(attempted, req.LoadInfo.GetIndexInfos()[0].GetIndexFilePaths()[0])
		return nativeErr
	}).Build().UnPatch()
	for _, cause := range []error{
		os.ErrNotExist,
		merr.SegcoreError(2017, "index removed"),
		merr.SegcoreError(2024, "invalid index"),
		merr.ErrDataIntegrity,
	} {
		nativeErr = cause
		require.ErrorIs(t, segment.Reopen(t.Context(), info), cause)
		require.Same(t, old, segment.LoadInfo())
	}
	nativeErr = nil
	info.IndexInfos[0].IndexFilePaths = []string{"new.idx"}
	require.NoError(t, segment.Reopen(t.Context(), info))
	require.Equal(t, []string{"old.idx", "old.idx", "old.idx", "old.idx", "new.idx"}, attempted)
	require.Equal(t, []string{"new.idx"}, segment.Indexes()[0].IndexInfo.GetIndexFilePaths())
}

func TestCreateStorageConfigTalonStages(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mode   string
		stages string
		want   uint32
		mask   uint32
	}{
		{name: "all_reads", mode: "1", stages: "all", want: 1, mask: ^uint32(0)},
		{name: "small_reads", mode: "2", stages: "all", want: 2, mask: ^uint32(0)},
		{name: "load_open_only", mode: "1", stages: "load_open", want: 1, mask: 1},
		{name: "load_open_small_reads", mode: "2", stages: "load_open", want: 2, mask: 1},
		{name: "disabled", mode: "0", stages: "all", want: 0, mask: ^uint32(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := &paramtable.ComponentParam{}
			params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil)))
			defer mockey.Mock(paramtable.Get).Return(params).Build().UnPatch()
			require.NoError(t, params.Save("common.storage.talon.mode", tc.mode))
			require.NoError(t, params.Save("common.storage.talon.enabledStages", tc.stages))
			require.NoError(t, params.Save("common.storage.talon.enableForExternalTable", "true"))
			require.NoError(t, params.Save("common.cloud.clusterId", "cluster-1"))
			for _, storageType := range []string{"remote", "local"} {
				require.NoError(t, params.Save(params.CommonCfg.StorageType.Key, storageType))
				config := createStorageConfig()
				assert.Equal(t, tc.want, config.GetTalonMode(), storageType)
				assert.Equal(t, tc.mask, config.GetTalonEnabledStages(), storageType)
				assert.Equal(t, params.CommonCfg.TalonNamespace(), config.GetTalonNamespace(), storageType)
				assert.True(t, config.GetTalonEnableForExternalTable())
				assert.Equal(t, tc.mode, params.CommonCfg.StorageTalonMode.GetValue())
				packedConfig := packed.CreateStorageConfig()
				assert.Equal(t, tc.want, packedConfig.GetTalonMode())
				assert.Equal(t, tc.mask, packedConfig.GetTalonEnabledStages())
				assert.Equal(t, config.GetTalonNamespace(), packedConfig.GetTalonNamespace())
			}
		})
	}
}

func TestGetLocalDiskUsage(t *testing.T) {
	duf := &diskUsageFetcher{
		usage: atomic.NewInt64(0),
		err:   atomic.NewError(nil),
	}
	loader := &segmentLoader{duf: duf}
	usage, err := loader.GetLocalDiskUsage()
	assert.NoError(t, err)
	assert.Zero(t, usage)

	duf.usage.Store(100)
	loader.committedResource.DiskSize = 20
	usage, err = loader.GetLocalDiskUsage()
	assert.NoError(t, err)
	assert.Equal(t, int64(100), usage)

	duf.err.Store(merr.WrapErrServiceInternalMsg("disk usage unavailable"))
	_, err = loader.GetLocalDiskUsage()
	assert.Error(t, err)
}

func TestSeparateLoadInfoV2LegacyStatsRoot(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for _, item := range []*paramtable.ParamItem{&params.CommonCfg.StorageType, &params.LocalStorageCfg.Path, &params.MinioCfg.RootPath} {
		key, value := item.Key, item.GetValue()
		t.Cleanup(func() { require.NoError(t, params.Save(key, value)) })
	}
	const localRoot = "/var/lib/milvus/data"
	require.NoError(t, params.Save(params.LocalStorageCfg.Path.Key, localRoot))
	require.NoError(t, params.Save(params.MinioCfg.RootPath.Key, "files"))
	for _, backend := range []struct{ name, root string }{{"local", localRoot}, {"remote", "files"}} {
		t.Run(backend.name, func(t *testing.T) {
			require.NoError(t, params.Save(params.CommonCfg.StorageType.Key, backend.name))
			for _, version := range []int64{storage.StorageV1, storage.StorageV2} {
				loadInfo := &querypb.SegmentLoadInfo{
					StorageVersion: version, CollectionID: 2, PartitionID: 3, SegmentID: 4,
					TextStatsLogs: map[int64]*datapb.TextIndexStats{
						106: {FieldID: 106, BuildID: 10, Version: 1, Files: []string{"index.v3"}},
					},
					JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
						107: {FieldID: 107, BuildID: 11, Version: 1, JsonKeyStatsDataFormat: 3, Files: []string{"meta.json", "shared_key_index/0", "shredding_data/0/0"}},
					},
				}
				_, _, textStats, _, jsonStats, textBases, jsonBases := separateLoadInfoV2(loadInfo, &schemapb.CollectionSchema{})
				assert.Equal(t, backend.root+"/text_log/10/1/2/3/4/106", textBases[106])
				assert.Equal(t, backend.root+"/json_stats/3/11/1/2/3/4/107", jsonBases[107])
				assert.Equal(t, loadInfo.TextStatsLogs, textStats)
				assert.Equal(t, loadInfo.JsonKeyStatsLogs, jsonStats)
			}
		})
	}
}

type SegmentLoaderSuite struct {
	suite.Suite
	loader Loader

	// Dependencies
	manager      *Manager
	rootPath     string
	chunkManager storage.ChunkManager

	// Data
	collectionID int64
	partitionID  int64
	segmentID    int64
	schema       *schemapb.CollectionSchema
	segmentNum   int
}

type eofRecordReader struct{}

func (eofRecordReader) Next() (storage.Record, error) {
	return nil, io.EOF
}

func (eofRecordReader) Close() error {
	return nil
}

type reopenTestCore struct{ segcore.CSegment }

type reopenDeltaReader struct {
	record storage.Record
	read   bool
}

func (r *reopenDeltaReader) Next() (storage.Record, error) {
	if r.read {
		return nil, io.EOF
	}
	r.read = true
	return r.record, nil
}

func (r *reopenDeltaReader) Close() error {
	r.record.Release()
	return nil
}

func newReopenTestSegment(schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo) *LocalSegment {
	return &LocalSegment{
		baseSegment: baseSegment{
			collection: NewCollectionWithoutSegcoreForTest(info.GetCollectionID(), schema),
			loadInfo:   atomic.NewPointer(info),
		},
		ptrLock:            state.NewLoadStateLock(state.LoadStateDataLoaded),
		csegment:           &reopenTestCore{},
		lastDeltaTimestamp: atomic.NewUint64(0),
		fieldIndexes:       typeutil.NewConcurrentMap[int64, *IndexedFieldInfo](),
	}
}

func TestReopenSegmentsExternalDeltalogs(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	statsKey := params.CommonCfg.EnabledJSONKeyStats.Key
	statsValue := params.CommonCfg.EnabledJSONKeyStats.GetValue()
	require.NoError(t, params.Save(statsKey, "false"))
	t.Cleanup(func() { require.NoError(t, params.Save(statsKey, statsValue)) })
	for _, scenario := range []struct {
		name      string
		virtualPK bool
		failure   string
		permanent bool
	}{
		{name: "real_pk_success", failure: "none"},
		{name: "virtual_pk_success", virtualPK: true, failure: "none"},
		{name: "reopen_failure", failure: "reopen"},
		{name: "read_failure", failure: "read"},
		{name: "apply_failure", failure: "apply"},
		{name: "permanent_read_failure", failure: "read", permanent: true},
		{name: "permanent_apply_failure", failure: "apply", permanent: true},
		{name: "virtual_pk_read_failure", virtualPK: true, failure: "read"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			failure := scenario.failure
			ctx := context.Background()
			manager := NewManager()
			schema := milvusTableCollectionSchema(scenario.virtualPK)
			schema.ExternalSource = "s3://source-bucket/snapshots/100/metadata/200.json"
			manager.Collection.(*collectionManager).collections[1000] = NewCollectionWithoutSegcoreForTest(1000, schema)
			oldInfo := &querypb.SegmentLoadInfo{
				CollectionID: 1000, SegmentID: 3000,
				ManifestPath: packed.MarshalManifestPath("files/insert_log/1000/2000/3000", 1),
			}
			newInfo := &querypb.SegmentLoadInfo{
				CollectionID: 1000, SegmentID: 3000,
				ManifestPath: packed.MarshalManifestPath("files/insert_log/1000/2000/3000", 2),
			}
			segment := newReopenTestSegment(schema, oldInfo)
			// Deletes from the old manifest were already applied; replay only
			// reads the newly added deltalog.
			segment.lastDeltaTimestamp.Store(50)
			manager.Segment.(*segmentManager).globalSegments.Put(ctx, SegmentTypeSealed, segment)
			loader := &segmentLoader{manager: manager, loadingSegments: typeutil.NewConcurrentMap[int64, *loadResult]()}
			resourcePatch := mockey.Mock((*segmentLoader).requestResource).Return(requestResourceResult{}, nil).Build()
			defer resourcePatch.UnPatch()
			freePatch := mockey.Mock((*segmentLoader).freeRequestResource).Return().Build()
			defer freePatch.UnPatch()

			injected := merr.Wrap(merr.ErrIoTooManyRequests, "injected reopen failure")
			if scenario.permanent {
				injected = merr.Wrap(merr.ErrParameterInvalid, "injected permanent failure")
			}
			var calls []string
			failed := false
			expectedInfo := oldInfo
			failOnce := func(stage string) error {
				calls = append(calls, stage)
				assert.Same(t, expectedInfo, segment.LoadInfo(), "load info must not be published before replay completes")
				if failure == stage && !failed {
					failed = true
					return injected
				}
				return nil
			}
			corePatch := mockey.Mock((*reopenTestCore).Reopen).To(
				func(_ *reopenTestCore, _ context.Context, req *segcore.ReopenRequest) error {
					assert.Same(t, newInfo, req.LoadInfo)
					return failOnce("reopen")
				}).Build()
			defer corePatch.UnPatch()
			sourcePath := "s3://source-bucket/files/insert_log/1/_delta/100"
			manifestPatch := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).To(
				func(path string, _ *indexpb.StorageConfig, _ packed.ExternalSpecContext, _ ...uint32) ([]*datapb.FieldBinlog, error) {
					assert.Equal(t, newInfo.ManifestPath, path)
					return []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{
						{LogPath: "s3://source-bucket/files/insert_log/1/_delta/40", TimestampTo: 40, EntriesNum: 1},
						{LogPath: sourcePath, TimestampTo: 100, EntriesNum: 1},
					}}}, nil
				}).Build()
			defer manifestPatch.UnPatch()
			pathsPatch := mockey.Mock(packed.GetDeltaLogPathsFromManifest).To(
				func(path string, _ *indexpb.StorageConfig, _ ...uint32) ([]string, error) {
					assert.Equal(t, newInfo.ManifestPath, path)
					return []string{sourcePath}, nil
				}).Build()
			defer pathsPatch.UnPatch()
			readerPatch := mockey.Mock(storage.NewDeltalogReader).To(
				func(_ context.Context, _ schemapb.DataType, paths []string, _ ...storage.RwOption) (storage.RecordReader, error) {
					assert.Equal(t, []string{sourcePath}, paths, "applied deltalogs are skipped")
					if err := failOnce("read"); err != nil {
						return nil, err
					}
					builder := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema([]arrow.Field{
						{Name: "pk", Type: arrow.PrimitiveTypes.Int64},
						{Name: "ts", Type: arrow.PrimitiveTypes.Int64},
					}, nil))
					defer builder.Release()
					builder.Field(0).(*array.Int64Builder).Append(42)
					builder.Field(1).(*array.Int64Builder).Append(100)
					return &reopenDeltaReader{record: storage.NewSimpleArrowRecord(builder.NewRecord(), map[storage.FieldID]int{0: 0, 1: 1})}, nil
				}).Build()
			defer readerPatch.UnPatch()
			var applied bool
			applyPatch := mockey.Mock((*LocalSegment).LoadDeltaData).To(
				func(_ *LocalSegment, _ context.Context, data *storage.DeltaData) error {
					require.EqualValues(t, 1, data.DeleteRowCount())
					assert.Equal(t, storage.NewInt64PrimaryKey(42), data.DeletePks().Get(0))
					assert.Equal(t, []uint64{100}, data.DeleteTimestamps())
					if err := failOnce("apply"); err != nil {
						return err
					}
					applied = true
					return nil
				}).Build()
			defer applyPatch.UnPatch()

			err := loader.ReopenSegments(ctx, []*querypb.SegmentLoadInfo{newInfo})
			if failure != "none" {
				require.ErrorIs(t, err, injected)
				assert.Equal(t, merr.Code(injected), merr.Code(err))
				assert.Equal(t, !scenario.permanent, merr.Status(err).GetRetriable())
				// The old load info stays reported, so QueryCoord retries the reopen.
				require.Same(t, oldInfo, segment.LoadInfo())
				require.False(t, applied)
				switch failure {
				case "reopen":
					assert.Equal(t, []string{"reopen"}, calls)
				case "read":
					assert.Equal(t, []string{"reopen", "read"}, calls)
				case "apply":
					assert.Equal(t, []string{"reopen", "read", "apply"}, calls)
				}
				calls = nil
				err = loader.ReopenSegments(ctx, []*querypb.SegmentLoadInfo{newInfo})
			}
			require.NoError(t, err)
			assert.True(t, applied)
			assert.Equal(t, []string{"reopen", "read", "apply"}, calls)
			assert.Same(t, newInfo, segment.LoadInfo())
		})
	}
}

func TestReopenSegmentsNonMilvusTableSkipsReplay(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	manager := NewManager()
	schema := mock_segcore.GenTestCollectionSchema("test", schemapb.DataType_Int64, false)
	schema.ExternalSource = "s3://bucket/data"
	schema.ExternalSpec = `{"format":"parquet"}`
	schema.Fields[0].ExternalField = "id"
	manager.Collection.(*collectionManager).collections[1000] = NewCollectionWithoutSegcoreForTest(1000, schema)
	loader := &segmentLoader{manager: manager, loadingSegments: typeutil.NewConcurrentMap[int64, *loadResult]()}
	resourcePatch := mockey.Mock((*segmentLoader).requestResource).Return(requestResourceResult{}, nil).Build()
	defer resourcePatch.UnPatch()
	freePatch := mockey.Mock((*segmentLoader).freeRequestResource).Return().Build()
	defer freePatch.UnPatch()
	coreCalls := 0
	corePatch := mockey.Mock((*reopenTestCore).Reopen).To(
		func(_ *reopenTestCore, _ context.Context, _ *segcore.ReopenRequest) error {
			coreCalls++
			return nil
		}).Build()
	defer corePatch.UnPatch()
	statsPatch := mockey.Mock((*LocalSegment).syncFieldJSONStatsFromLoadInfo).Return().Build()
	defer statsPatch.UnPatch()
	replayPatch := mockey.Mock((*segmentLoader).loadDeltalogs).To(
		func(_ *segmentLoader, _ context.Context, _ Segment, _ *querypb.SegmentLoadInfo) error {
			t.Fatal("non-milvus-table reopen must not load deltalogs")
			return nil
		}).Build()
	defer replayPatch.UnPatch()
	info := &querypb.SegmentLoadInfo{CollectionID: 1000, SegmentID: 1}
	segment := newReopenTestSegment(schema, info)
	manager.Segment.(*segmentManager).globalSegments.Put(ctx, SegmentTypeSealed, segment)
	newInfo := &querypb.SegmentLoadInfo{CollectionID: 1000, SegmentID: 1}
	require.NoError(t, loader.ReopenSegments(ctx, []*querypb.SegmentLoadInfo{newInfo}))
	assert.Equal(t, 1, coreCalls)
	assert.Same(t, newInfo, segment.LoadInfo())
}

func TestReopenSegmentsSkipsReplayForUnchangedDeltaSource(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	manager := NewManager()
	schema := milvusTableCollectionSchema(false)
	schema.ExternalSource = "s3://source-bucket/snapshot"
	manager.Collection.(*collectionManager).collections[1000] = NewCollectionWithoutSegcoreForTest(1000, schema)
	loader := &segmentLoader{manager: manager, loadingSegments: typeutil.NewConcurrentMap[int64, *loadResult]()}
	resourcePatch := mockey.Mock((*segmentLoader).requestResource).Return(requestResourceResult{}, nil).Build()
	defer resourcePatch.UnPatch()
	freePatch := mockey.Mock((*segmentLoader).freeRequestResource).Return().Build()
	defer freePatch.UnPatch()
	coreCalls := 0
	corePatch := mockey.Mock((*reopenTestCore).Reopen).To(
		func(_ *reopenTestCore, _ context.Context, _ *segcore.ReopenRequest) error {
			coreCalls++
			return nil
		}).Build()
	defer corePatch.UnPatch()
	statsPatch := mockey.Mock((*LocalSegment).syncFieldJSONStatsFromLoadInfo).Return().Build()
	defer statsPatch.UnPatch()
	replays := 0
	replayPatch := mockey.Mock((*segmentLoader).loadDeltalogs).To(
		func(_ *segmentLoader, _ context.Context, _ Segment, _ *querypb.SegmentLoadInfo) error {
			replays++
			return nil
		}).Build()
	defer replayPatch.UnPatch()

	manifest := packed.MarshalManifestPath("files/insert_log/1000/2000/3000", 2)
	deltalogs := func(path string) []*datapb.FieldBinlog {
		return []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: path, TimestampTo: 100}}}}
	}
	current := &querypb.SegmentLoadInfo{CollectionID: 1000, SegmentID: 3000, ManifestPath: manifest, Deltalogs: deltalogs("delta/1")}
	segment := newReopenTestSegment(schema, current)
	manager.Segment.(*segmentManager).globalSegments.Put(ctx, SegmentTypeSealed, segment)

	for _, test := range []struct {
		name     string
		mutate   func(*querypb.SegmentLoadInfo)
		replayed bool
	}{
		{name: "index_only", mutate: func(i *querypb.SegmentLoadInfo) {
			i.IndexInfos = []*querypb.FieldIndexInfo{{FieldID: 101, IndexID: 10}}
		}},
		{name: "manifest_changed", replayed: true, mutate: func(i *querypb.SegmentLoadInfo) {
			i.ManifestPath = packed.MarshalManifestPath("files/insert_log/1000/2000/3000", 3)
		}},
		{name: "deltalogs_changed", replayed: true, mutate: func(i *querypb.SegmentLoadInfo) {
			i.Deltalogs = deltalogs("delta/2")
		}},
		{name: "child_manifests", replayed: true, mutate: func(i *querypb.SegmentLoadInfo) {
			i.ChildManifestPaths = []string{"child"}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			segment.loadInfo.Store(current)
			coreCalls, replays = 0, 0
			incoming := &querypb.SegmentLoadInfo{CollectionID: 1000, SegmentID: 3000, ManifestPath: manifest, Deltalogs: deltalogs("delta/1")}
			test.mutate(incoming)
			require.NoError(t, loader.ReopenSegments(ctx, []*querypb.SegmentLoadInfo{incoming}))
			assert.Equal(t, 1, coreCalls)
			if test.replayed {
				assert.Equal(t, 1, replays)
			} else {
				assert.Zero(t, replays)
			}
		})
	}
}

type deltaLoadTestSegment struct {
	Segment

	id           int64
	collectionID int64
	lastDeltaTs  uint64
	deltaData    *storage.DeltaData
}

func (s *deltaLoadTestSegment) ID() int64 {
	return s.id
}

func (s *deltaLoadTestSegment) Collection() int64 {
	return s.collectionID
}

func (s *deltaLoadTestSegment) LastDeltaTimestamp() uint64 {
	return s.lastDeltaTs
}

func (s *deltaLoadTestSegment) LoadDeltaData(ctx context.Context, deltaData *storage.DeltaData) error {
	s.deltaData = deltaData
	return nil
}

func TestLoadDeltalogsExternalRealPKManifestReadsSourceDeltas(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	ctx := context.Background()

	collectionID := int64(1000)
	schema := milvusTableCollectionSchema(false)
	schema.ExternalSource = "s3://source-bucket/snapshots/100/metadata/200.json"

	manager := NewManager()
	err := manager.Collection.PutOrRef(collectionID, schema, nil, &querypb.LoadMetaInfo{
		LoadType:     querypb.LoadType_LoadCollection,
		CollectionID: collectionID,
	})
	if !assert.NoError(t, err) {
		return
	}
	defer manager.Collection.Unref(collectionID, 1)

	loader := &segmentLoader{manager: manager}
	segment := &deltaLoadTestSegment{id: 3000, collectionID: collectionID}

	sourceDeltaPath := "s3://source-bucket/files/insert_log/1/_delta/100"
	manifestPath := packed.MarshalManifestPath("files/insert_log/100/200/300", 1)

	patchSourceDeltalogs := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).
		Return([]*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath:    sourceDeltaPath,
				EntriesNum: 1,
			}},
		}}, nil).
		Build()
	defer patchSourceDeltalogs.UnPatch()

	readerCalled := atomic.NewInt32(0)
	var gotPathSets [][]string
	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			gotPathSets = append(gotPathSets, append([]string(nil), paths...))
			return eofRecordReader{}, nil
		},
	).Build()
	defer patchReader.UnPatch()

	err = loader.loadDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:    segment.id,
		CollectionID: collectionID,
		ManifestPath: manifestPath,
	})

	assert.NoError(t, err)
	assert.NotNil(t, segment.deltaData)
	assert.EqualValues(t, 1, readerCalled.Load())
	assert.Equal(t, [][]string{{sourceDeltaPath}}, gotPathSets)
}

func TestLoadDeltalogsExternalRealPKManifestRejectsTargetDeltas(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	ctx := context.Background()

	collectionID := int64(1000)
	schema := milvusTableCollectionSchema(false)
	schema.ExternalSource = "s3://source-bucket/snapshots/100/metadata/200.json"

	manager := NewManager()
	err := manager.Collection.PutOrRef(collectionID, schema, nil, &querypb.LoadMetaInfo{
		LoadType:     querypb.LoadType_LoadCollection,
		CollectionID: collectionID,
	})
	if !assert.NoError(t, err) {
		return
	}
	defer manager.Collection.Unref(collectionID, 1)

	loader := &segmentLoader{manager: manager}
	segment := &deltaLoadTestSegment{id: 3000, collectionID: collectionID}

	targetDeltaPath := "files/insert_log/100/200/300/_delta/88"
	manifestPath := packed.MarshalManifestPath("files/insert_log/100/200/300", 1)

	patchSourceDeltalogs := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).
		Return([]*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath:    targetDeltaPath,
				EntriesNum: 1,
			}},
		}}, nil).
		Build()
	defer patchSourceDeltalogs.UnPatch()

	readerCalled := atomic.NewInt32(0)
	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			return eofRecordReader{}, nil
		},
	).Build()
	defer patchReader.UnPatch()

	err = loader.loadDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:    segment.id,
		CollectionID: collectionID,
		ManifestPath: manifestPath,
	})

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "real-PK manifest must not contain target-owned deltalog")
	assert.EqualValues(t, 0, readerCalled.Load())
}

func (suite *SegmentLoaderSuite) SetupSuite() {
	paramtable.Init()
	suite.rootPath = suite.T().Name()
	suite.collectionID = rand.Int63()
	suite.partitionID = rand.Int63()
	suite.segmentID = rand.Int63()
	suite.segmentNum = 5
	initcore.InitExecExpressionFunctionFactory()
}

func (suite *SegmentLoaderSuite) SetupTest() {
	ctx := context.Background()

	// TODO:: cpp chunk manager not support local chunk manager
	// suite.chunkManager = storage.NewLocalChunkManager(storage.RootPath(
	//	fmt.Sprintf("/tmp/milvus-ut/%d", rand.Int63())))
	chunkManagerFactory := storage.NewTestChunkManagerFactory(paramtable.Get(), suite.rootPath)
	suite.chunkManager, _ = chunkManagerFactory.NewPersistentStorageChunkManager(ctx)

	// Dependencies
	suite.manager = NewManager()
	suite.loader = NewLoader(ctx, suite.manager, suite.chunkManager)
	initcore.InitRemoteChunkManager(paramtable.Get())
	initcore.InitLocalChunkManager(suite.rootPath)
	initcore.InitMmapManager(paramtable.Get(), 1)
	initcore.InitTieredStorage(paramtable.Get())
	initcore.InitLocalArrowFileSystem(suite.rootPath)
	initcore.InitRemoteArrowFileSystem(paramtable.Get())

	// Data
	suite.schema = mock_segcore.GenTestCollectionSchema("test", schemapb.DataType_Int64, false)
	indexMeta := mock_segcore.GenTestIndexMeta(suite.collectionID, suite.schema)
	loadMeta := &querypb.LoadMetaInfo{
		LoadType:     querypb.LoadType_LoadCollection,
		CollectionID: suite.collectionID,
		PartitionIDs: []int64{suite.partitionID},
	}
	suite.manager.Collection.PutOrRef(suite.collectionID, suite.schema, indexMeta, loadMeta)
}

func (suite *SegmentLoaderSuite) TearDownTest() {
	ctx := context.Background()
	for i := 0; i < suite.segmentNum; i++ {
		suite.manager.Segment.Remove(context.Background(), suite.segmentID+int64(i), querypb.DataScope_All)
	}
	suite.chunkManager.RemoveWithPrefix(ctx, suite.rootPath)
}

func (suite *SegmentLoaderSuite) TestLoad() {
	ctx := context.Background()

	msgLength := 4

	// Load sealed
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.NoError(err)

	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.NoError(err)

	// Load growing
	binlogs, statsLogs, err = mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID+1,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.NoError(err)

	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeGrowing, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID + 1,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.NoError(err)
}

func (suite *SegmentLoaderSuite) TestLoadFail() {
	ctx := context.Background()

	msgLength := 4

	// Load sealed
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.NoError(err)

	// make file & binlog mismatch
	for _, binlog := range binlogs {
		for _, log := range binlog.GetBinlogs() {
			log.LogPath = log.LogPath + "-suffix"
		}
	}

	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.Error(err)
}

func (suite *SegmentLoaderSuite) TestLoadSealedNilCandidateFailureCleanup() {
	for _, stage := range []string{"data", "delta"} {
		suite.Run(stage, func() {
			ctx := context.Background()
			loader := suite.loader.(*segmentLoader)
			loadErr := errors.New("injected load failure")
			var captured *LocalSegment
			loadData := mockey.Mock((*segmentLoader).LoadSegment).To(
				func(_ *segmentLoader, _ context.Context, segment Segment, _ *querypb.SegmentLoadInfo) error {
					captured = segment.(*LocalSegment)
					suite.Nil(captured.pkCandidate)
					if stage == "data" {
						return loadErr
					}
					return nil
				}).Build()
			defer loadData.UnPatch()
			loadDeltas := mockey.Mock((*segmentLoader).loadDeltalogs).Return(loadErr).Build()
			defer loadDeltas.UnPatch()

			loaded, err := loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
				SegmentID: suite.segmentID, PartitionID: suite.partitionID, CollectionID: suite.collectionID,
				InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
			})
			suite.Require().ErrorIs(err, loadErr)
			suite.Empty(loaded)
			suite.Require().NotNil(captured)
			suite.False(captured.ptrLock.PinIfNotReleased())
			suite.NotPanics(func() { captured.Release(ctx) })
			suite.Nil(loader.manager.Segment.GetWithType(suite.segmentID, SegmentTypeSealed))
			suite.False(loader.loadingSegments.Contain(suite.segmentID))
			suite.True(loader.committedResource.IsZero())
		})
	}
}

func (suite *SegmentLoaderSuite) TestLoadMultipleSegments() {
	ctx := context.Background()
	loadInfos := make([]*querypb.SegmentLoadInfo, 0, suite.segmentNum)

	msgLength := 100
	// Load sealed
	for i := 0; i < suite.segmentNum; i++ {
		segmentID := suite.segmentID + int64(i)
		binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
			suite.collectionID,
			suite.partitionID,
			segmentID,
			msgLength,
			suite.schema,
			suite.chunkManager,
		)
		suite.NoError(err)
		loadInfos = append(loadInfos, &querypb.SegmentLoadInfo{
			SegmentID:     segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			BinlogPaths:   binlogs,
			Statslogs:     statsLogs,
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
	}

	segments, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, loadInfos...)
	suite.NoError(err)

	// Regular sealed workers do not load PK candidates.
	suite.Require().Len(segments, suite.segmentNum)
	for _, segment := range segments {
		suite.False(segment.PkCandidateExist())
	}

	// Load growing
	loadInfos = loadInfos[:0]
	for i := 0; i < suite.segmentNum; i++ {
		segmentID := suite.segmentID + int64(suite.segmentNum) + int64(i)
		binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
			suite.collectionID,
			suite.partitionID,
			segmentID,
			msgLength,
			suite.schema,
			suite.chunkManager,
		)
		suite.NoError(err)
		loadInfos = append(loadInfos, &querypb.SegmentLoadInfo{
			SegmentID:     segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			BinlogPaths:   binlogs,
			Statslogs:     statsLogs,
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
	}

	segments, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeGrowing, 0, loadInfos...)
	suite.NoError(err)
	// Should load bloom filter with growing segments
	for _, segment := range segments {
		for pk := 0; pk < 100; pk++ {
			lc := storage.NewLocationsCache(storage.NewInt64PrimaryKey(int64(pk)))
			pkReady := segment.PkCandidateExist()
			suite.True(pkReady)
			exist := segment.MayPkExist(lc)
			suite.True(exist)
		}
	}
}

func (suite *SegmentLoaderSuite) TestLoadWithIndex() {
	ctx := context.Background()
	loadInfos := make([]*querypb.SegmentLoadInfo, 0, suite.segmentNum)

	msgLength := 100
	// Load sealed
	for i := 0; i < suite.segmentNum; i++ {
		segmentID := suite.segmentID + int64(i)
		binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
			suite.collectionID,
			suite.partitionID,
			segmentID,
			msgLength,
			suite.schema,
			suite.chunkManager,
		)
		suite.NoError(err)

		vecFields := funcutil.GetVecFieldIDs(suite.schema)
		indexInfo, err := mock_segcore.GenAndSaveIndex(
			suite.collectionID,
			suite.partitionID,
			segmentID,
			vecFields[0],
			msgLength,
			mock_segcore.IndexFaissIVFFlat,
			metric.L2,
			suite.chunkManager,
		)
		suite.NoError(err)
		loadInfos = append(loadInfos, &querypb.SegmentLoadInfo{
			SegmentID:     segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			BinlogPaths:   binlogs,
			Statslogs:     statsLogs,
			IndexInfos:    []*querypb.FieldIndexInfo{indexInfo},
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
	}

	segments, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, loadInfos...)
	suite.NoError(err)

	vecFields := funcutil.GetVecFieldIDs(suite.schema)
	for _, segment := range segments {
		suite.True(segment.ExistIndex(vecFields[0]))
	}
}

func (suite *SegmentLoaderSuite) TestLoadWithIndexPreferFieldDataWhenIndexHasRawData() {
	ctx := context.Background()
	loadInfos := make([]*querypb.SegmentLoadInfo, 0, suite.segmentNum)

	msgLength := 100
	oldPreferFieldData := paramtable.Get().QueryNodeCfg.PreferFieldDataWhenIndexHasRawData.SwapTempValue("true")
	initcore.SyncPreferFieldDataWhenIndexHasRawData(ctx, paramtable.Get())
	defer func() {
		paramtable.Get().QueryNodeCfg.PreferFieldDataWhenIndexHasRawData.SwapTempValue(oldPreferFieldData)
		initcore.SyncPreferFieldDataWhenIndexHasRawData(ctx, paramtable.Get())
	}()

	for i := 0; i < suite.segmentNum; i++ {
		segmentID := suite.segmentID + int64(i)
		binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
			suite.collectionID,
			suite.partitionID,
			segmentID,
			msgLength,
			suite.schema,
			suite.chunkManager,
		)
		suite.NoError(err)

		vecFields := funcutil.GetVecFieldIDs(suite.schema)
		indexInfo, err := mock_segcore.GenAndSaveIndex(
			suite.collectionID,
			suite.partitionID,
			segmentID,
			vecFields[0],
			msgLength,
			mock_segcore.IndexFaissIVFFlat,
			metric.L2,
			suite.chunkManager,
		)
		suite.NoError(err)
		loadInfos = append(loadInfos, &querypb.SegmentLoadInfo{
			SegmentID:     segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			BinlogPaths:   binlogs,
			Statslogs:     statsLogs,
			IndexInfos:    []*querypb.FieldIndexInfo{indexInfo},
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
	}

	segments, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, loadInfos...)
	suite.NoError(err)

	vecFields := funcutil.GetVecFieldIDs(suite.schema)
	for _, segment := range segments {
		suite.True(segment.ExistIndex(vecFields[0]))
		suite.True(segment.HasRawData(vecFields[0]))

		localSegment, ok := segment.(*LocalSegment)
		suite.True(ok)
		suite.True(localSegment.HasFieldData(vecFields[0]))
	}
}

// Negative counterpart: with the flag off (default) and the index already
// holding raw data, the loader must skip loading the field data — otherwise
// the memory-saving behavior relied on by existing deployments is broken.
func (suite *SegmentLoaderSuite) TestLoadWithIndexSkipsFieldDataByDefault() {
	ctx := context.Background()
	loadInfos := make([]*querypb.SegmentLoadInfo, 0, suite.segmentNum)

	msgLength := 100
	oldPreferFieldData := paramtable.Get().QueryNodeCfg.PreferFieldDataWhenIndexHasRawData.SwapTempValue("false")
	initcore.SyncPreferFieldDataWhenIndexHasRawData(ctx, paramtable.Get())
	defer func() {
		paramtable.Get().QueryNodeCfg.PreferFieldDataWhenIndexHasRawData.SwapTempValue(oldPreferFieldData)
		initcore.SyncPreferFieldDataWhenIndexHasRawData(ctx, paramtable.Get())
	}()

	for i := 0; i < suite.segmentNum; i++ {
		segmentID := suite.segmentID + int64(i)
		binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
			suite.collectionID,
			suite.partitionID,
			segmentID,
			msgLength,
			suite.schema,
			suite.chunkManager,
		)
		suite.NoError(err)

		vecFields := funcutil.GetVecFieldIDs(suite.schema)
		indexInfo, err := mock_segcore.GenAndSaveIndex(
			suite.collectionID,
			suite.partitionID,
			segmentID,
			vecFields[0],
			msgLength,
			mock_segcore.IndexFaissIVFFlat,
			metric.L2,
			suite.chunkManager,
		)
		suite.NoError(err)
		loadInfos = append(loadInfos, &querypb.SegmentLoadInfo{
			SegmentID:     segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			BinlogPaths:   binlogs,
			Statslogs:     statsLogs,
			IndexInfos:    []*querypb.FieldIndexInfo{indexInfo},
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
	}

	segments, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, loadInfos...)
	suite.NoError(err)

	vecFields := funcutil.GetVecFieldIDs(suite.schema)
	for _, segment := range segments {
		suite.True(segment.ExistIndex(vecFields[0]))
		suite.True(segment.HasRawData(vecFields[0]))

		localSegment, ok := segment.(*LocalSegment)
		suite.True(ok)
		suite.False(localSegment.HasFieldData(vecFields[0]))
	}
}

func (suite *SegmentLoaderSuite) TestLoadBloomFilter() {
	ctx := context.Background()
	loadInfos := make([]*querypb.SegmentLoadInfo, 0, suite.segmentNum)

	msgLength := 100
	// Load sealed
	for i := 0; i < suite.segmentNum; i++ {
		segmentID := suite.segmentID + int64(i)
		binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
			suite.collectionID,
			suite.partitionID,
			segmentID,
			msgLength,
			suite.schema,
			suite.chunkManager,
		)
		suite.NoError(err)

		loadInfos = append(loadInfos, &querypb.SegmentLoadInfo{
			SegmentID:     segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			BinlogPaths:   binlogs,
			Statslogs:     statsLogs,
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
	}

	bfs, err := suite.loader.LoadBloomFilterSet(ctx, suite.collectionID, loadInfos...)
	suite.NoError(err)

	for _, bf := range bfs {
		for pk := 0; pk < 100; pk++ {
			lc := storage.NewLocationsCache(storage.NewInt64PrimaryKey(int64(pk)))
			exist := bf.MayPkExist(lc)
			suite.Require().True(exist)
		}
	}
}

func TestLoadGrowingStatsPreservesBloomFilterBehavior(t *testing.T) {
	type statsChunkManager struct{ storage.ChunkManager }
	paramtable.Init()
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))
	ctx := context.Background()
	schema := mock_segcore.GenTestCollectionSchema("growing-stats", schemapb.DataType_Int64, false)
	pkField := GetPkField(schema)
	const bm25FieldID int64 = 200
	pkStats, err := storage.NewPrimaryKeyStats(pkField.GetFieldID(), int64(schemapb.DataType_Int64), 1)
	require.NoError(t, err)
	pkStats.Update(storage.NewInt64PrimaryKey(42))
	writer := &storage.StatsWriter{}
	require.NoError(t, writer.Generate(pkStats))
	bm25Stats := storage.NewBM25Stats()
	bm25Stats.Append(map[uint32]float32{1: 2})
	bm25Bytes, err := bm25Stats.Serialize()
	require.NoError(t, err)
	injected := errors.New("stats unavailable")

	for _, tc := range []struct {
		name      string
		enabled   bool
		skip      bool
		failStage string
	}{
		{name: "BF enabled", enabled: true},
		{name: "skip growing BF", enabled: true, skip: true},
		{name: "global BF disabled"},
		{name: "global BF disabled and skip growing BF", skip: true},
		{name: "BF read fails", enabled: true, failStage: "bf"},
		{name: "BF read fails with global BF disabled", failStage: "bf"},
		{name: "BF read fails with skip growing BF", enabled: true, skip: true, failStage: "bf"},
		{name: "BM25 read fails with global BF enabled", enabled: true, failStage: "bm25"},
		{name: "BM25 read fails with global BF disabled", failStage: "bm25"},
		{name: "BM25 path resolution fails with global BF disabled", failStage: "paths"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := paramtable.Get()
			oldEnabled := params.CommonCfg.BloomFilterEnabled.SwapTempValue(fmt.Sprint(tc.enabled))
			defer params.CommonCfg.BloomFilterEnabled.SwapTempValue(oldEnabled)
			oldSkip := params.QueryNodeCfg.SkipGrowingSegmentBF.SwapTempValue(fmt.Sprint(tc.skip))
			defer params.QueryNodeCfg.SkipGrowingSegmentBF.SwapTempValue(oldSkip)
			info := &querypb.SegmentLoadInfo{
				CollectionID: 100, PartitionID: 10, SegmentID: 1,
				InsertChannel: "by-dev-rootcoord-dml_0_100v0",
				Statslogs: []*datapb.FieldBinlog{{
					FieldID: pkField.GetFieldID(),
					Binlogs: []*datapb.Binlog{{LogPath: "bf/100"}},
				}},
				Bm25Logs: []*datapb.FieldBinlog{{
					FieldID: bm25FieldID,
					Binlogs: []*datapb.Binlog{{LogPath: "bm25/100"}},
				}},
			}
			collection := NewCollectionWithoutSegcoreForTest(100, schema)
			manager := NewManager()
			manager.Collection.(*collectionManager).collections[100] = collection
			base, err := newBaseSegment(collection, SegmentTypeGrowing, 0, info)
			require.NoError(t, err)
			// Preserve the existing behavior: both switches leave initial BF loading unchanged.
			assert.Equal(t, tc.skip, base.skipGrowingBF)
			require.NotNil(t, base.pkCandidate)
			segment := &LocalSegment{
				baseSegment: base, manager: manager.Segment,
				bm25StatsHolder: newBM25StatsHolder(),
				relatedDataSize: atomic.NewInt64(0), binlogSize: atomic.NewInt64(0),
			}
			defer segment.Refund()
			loadData := mockey.Mock((*LocalSegment).Load).Return(nil).Build()
			defer loadData.UnPatch()
			cm := &statsChunkManager{}
			var reads []string
			read := mockey.Mock((*statsChunkManager).MultiRead).To(
				func(_ *statsChunkManager, _ context.Context, paths []string) ([][]byte, error) {
					require.Len(t, paths, 1)
					reads = append(reads, paths[0])
					switch paths[0] {
					case "bf/100":
						if tc.failStage == "bf" {
							return nil, injected
						}
						return [][]byte{writer.GetBuffer()}, nil
					case "bm25/100":
						if tc.failStage == "bm25" {
							return nil, injected
						}
						return [][]byte{bm25Bytes}, nil
					default:
						t.Fatalf("unexpected stats path %q", paths[0])
						return nil, nil
					}
				}).Build()
			defer read.UnPatch()
			if tc.failStage == "paths" {
				paths := mockey.Mock((*packed.StatsResolver).BM25StatsPaths).Return(nil, injected).Build()
				defer paths.UnPatch()
			}
			loader := &segmentLoader{cm: cm, manager: manager}
			err = loader.LoadSegment(ctx, segment, info)
			wantReads := []string{"bf/100"}
			if tc.failStage != "bf" && tc.failStage != "paths" {
				wantReads = append(wantReads, "bm25/100")
			}
			assert.Equal(t, wantReads, reads)
			if tc.failStage != "" {
				require.ErrorIs(t, err, injected)
				assert.Empty(t, segment.GetBM25Stats())
				return
			}
			require.NoError(t, err)
			stats := segment.GetBM25Stats()
			require.Contains(t, stats, bm25FieldID)
			assert.Equal(t, int64(1), stats[bm25FieldID].NumRow())
			assert.Equal(t, int64(2), stats[bm25FieldID].NumToken())
			assert.True(t, segment.PkCandidateExist())
			segment.UpdatePkCandidate([]storage.PrimaryKey{storage.NewInt64PrimaryKey(84)})
			segment.baseSegment.UpdatePkCandidate([]storage.PrimaryKey{storage.NewInt64PrimaryKey(85)})
			// SkipGrowingSegmentBF only bypasses subsequent maintenance and filtering.
			for _, pk := range []int64{84, 85} {
				assert.Equal(t, !tc.skip, segment.pkCandidate.MayPkExist(storage.NewLocationsCache(storage.NewInt64PrimaryKey(pk))))
			}
			for _, pk := range []int64{42, 84, 85} {
				assert.True(t, segment.MayPkExist(storage.NewLocationsCache(storage.NewInt64PrimaryKey(pk))))
			}
			missing := storage.NewInt64PrimaryKey(1000)
			assert.Equal(t, tc.skip, segment.MayPkExist(storage.NewLocationsCache(missing)))
			assert.Equal(t, []bool{tc.skip}, segment.BatchPkExist(storage.NewBatchLocationsCache([]storage.PrimaryKey{missing})))
			assert.True(t, segment.PkCandidateExist())
			require.NotNil(t, segment.pkCandidate)
		})
	}
}

func (suite *SegmentLoaderSuite) TestLoadWithoutBloomFilter() {
	paramtable.Get().Save(paramtable.Get().CommonCfg.BloomFilterEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().CommonCfg.BloomFilterEnabled.Key)

	ctx := context.Background()
	msgLength := 100

	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.NoError(err)

	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	}

	segments, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, loadInfo)
	suite.NoError(err)
	suite.Len(segments, 1)
	suite.False(segments[0].PkCandidateExist())

	bfs, err := suite.loader.LoadBloomFilterSet(ctx, suite.collectionID, loadInfo)
	suite.NoError(err)
	suite.NotNil(bfs)
	suite.Len(bfs, 1)
	suite.False(bfs[0].PkCandidateExist()) // metadata-only stub when BF disabled
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogs() {
	ctx := context.Background()
	loadInfos := make([]*querypb.SegmentLoadInfo, 0, suite.segmentNum)

	msgLength := 100
	// Load sealed
	for i := 0; i < suite.segmentNum; i++ {
		segmentID := suite.segmentID + int64(i)
		binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
			suite.collectionID,
			suite.partitionID,
			segmentID,
			msgLength,
			suite.schema,
			suite.chunkManager,
		)
		suite.NoError(err)

		// Delete PKs 1, 2
		deltaLogs, err := mock_segcore.SaveDeltaLog(suite.collectionID,
			suite.partitionID,
			segmentID,
			suite.chunkManager,
		)
		suite.NoError(err)

		loadInfos = append(loadInfos, &querypb.SegmentLoadInfo{
			SegmentID:     segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			BinlogPaths:   binlogs,
			Statslogs:     statsLogs,
			Deltalogs:     deltaLogs,
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
	}

	segments, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeGrowing, 0, loadInfos...)
	suite.NoError(err)

	for _, segment := range segments {
		suite.Equal(int64(100-2), segment.RowNum())
		for pk := 0; pk < 100; pk++ {
			if pk == 1 || pk == 2 {
				continue
			}
			lc := storage.NewLocationsCache(storage.NewInt64PrimaryKey(int64(pk)))
			exist := segment.MayPkExist(lc)
			suite.Require().True(exist)
		}
	}
}

func (suite *SegmentLoaderSuite) TestLoadVirtualPKExternalCollectionLoadsDeltaLogs() {
	ctx := context.Background()
	suite.schema.ExternalSource = "s3://bucket/source"
	suite.schema.ExternalSpec = `{"format":"milvus-table"}`
	pkField := GetPkField(suite.schema)
	suite.Require().NotNil(pkField)
	pkField.Name = common.VirtualPKFieldName
	for _, field := range suite.schema.GetFields() {
		if !field.GetIsPrimaryKey() && field.GetFieldID() >= common.StartOfUserFieldID {
			field.ExternalField = field.GetName()
		}
	}
	suite.Require().NoError(suite.manager.Collection.UpdateSchema(suite.collectionID, suite.schema, 1))

	msgLength := 100
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	deltaLogs, err := mock_segcore.SaveDeltaLog(suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	segments, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		Deltalogs:     deltaLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.Require().NoError(err)
	suite.Require().Len(segments, 1)
	suite.Equal(int64(msgLength-2), segments[0].RowNum())
	suite.False(segments[0].PkCandidateExist())
}

func (suite *SegmentLoaderSuite) TestLoadSealedExternalRealPKSkipsBloomFilter() {
	ctx := context.Background()
	loadInfo, _, _ := suite.makeExternalRealPKBFLoadInfo(ctx)
	pkField := GetPkField(suite.schema)
	pkField.ExternalField = pkField.GetName()
	suite.Require().NoError(suite.manager.Collection.UpdateSchema(suite.collectionID, suite.schema, 1))

	loader := suite.loader.(*segmentLoader)
	// Isolate candidate loading from segcore and delta-file I/O.
	loadData := mockey.Mock((*segmentLoader).LoadSegment).Return(nil).Build()
	defer loadData.UnPatch()
	loadDeltas := mockey.Mock((*segmentLoader).loadDeltalogs).Return(nil).Build()
	defer loadDeltas.UnPatch()
	readBF := mockey.Mock(packed.ReadFileWithExternalSpec).
		Return(nil, errors.New("worker must not load sealed bloom filters")).Build()
	defer readBF.UnPatch()

	segments, err := loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, loadInfo)
	suite.Require().NoError(err)
	suite.Require().Len(segments, 1)
	suite.False(segments[0].PkCandidateExist())
	suite.Zero(readBF.Times())
}

func TestDetectVirtualPKCollisions(t *testing.T) {
	const segmentID int64 = 42
	const collidingID int64 = segmentID + 1<<32
	for _, tc := range []struct {
		name string
		ids  []int64
		want []int64
	}{
		{name: "empty batch"},
		{name: "same segment", ids: []int64{segmentID}},
		{name: "different truncated IDs", ids: []int64{segmentID, segmentID + 1}},
		{name: "one collision", ids: []int64{segmentID, collidingID}, want: []int64{collidingID}},
		{name: "multiple collisions", ids: []int64{collidingID, segmentID + 1, collidingID + 1<<32}, want: []int64{collidingID, collidingID + 1<<32}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var infos []*querypb.SegmentLoadInfo
			for _, id := range tc.ids {
				infos = append(infos, &querypb.SegmentLoadInfo{SegmentID: id})
			}
			assert.Equal(t, tc.want, detectVirtualPKCollisions(segmentID, infos))
		})
	}
}

func (suite *SegmentLoaderSuite) TestLoadVirtualPKCollisionWarnings() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	baseSchema := proto.Clone(suite.schema).(*schemapb.CollectionSchema)
	for i, tc := range []struct {
		name          string
		format        string
		realPK        bool
		distinctIDs   bool
		disableBF     bool
		alreadyLoaded bool
		wantWarnings  bool
	}{
		{name: "virtual milvus-table", format: "milvus-table", wantWarnings: true},
		{name: "virtual parquet", format: "parquet", wantWarnings: true},
		{name: "BF disabled", format: "milvus-table", disableBF: true, wantWarnings: true},
		{name: "distinct truncated IDs", format: "milvus-table", distinctIDs: true},
		{name: "internal collection"},
		{name: "real PK milvus-table", format: "milvus-table", realPK: true},
		{name: "already loaded segment excluded", format: "milvus-table", alreadyLoaded: true},
	} {
		suite.Run(tc.name, func() {
			t := suite.T()
			schema := proto.Clone(baseSchema).(*schemapb.CollectionSchema)
			if tc.format != "" {
				schema.ExternalSource = "s3://bucket/source"
				schema.ExternalSpec = fmt.Sprintf(`{"format":%q}`, tc.format)
				for _, field := range schema.GetFields() {
					if field.GetIsPrimaryKey() && !tc.realPK {
						field.Name = common.VirtualPKFieldName
					} else if field.GetFieldID() >= common.StartOfUserFieldID {
						field.ExternalField = field.GetName()
					}
				}
			}
			require.NoError(t, suite.manager.Collection.UpdateSchema(suite.collectionID, schema, uint64(i+1)))
			if tc.disableBF {
				item := &paramtable.Get().CommonCfg.BloomFilterEnabled
				oldValue := item.SwapTempValue("false")
				defer item.SwapTempValue(oldValue)
			}
			ids := []int64{suite.segmentID, suite.segmentID + 1<<32}
			if tc.distinctIDs {
				ids[1]++
			}
			var infos []*querypb.SegmentLoadInfo
			for _, id := range ids {
				infos = append(infos, &querypb.SegmentLoadInfo{
					CollectionID: suite.collectionID, PartitionID: suite.partitionID, SegmentID: id,
					InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
				})
				defer suite.manager.Segment.Remove(ctx, id, querypb.DataScope_All)
			}
			// Exercise Load with real segment creation while isolating data-file I/O.
			loadData := mockey.Mock((*segmentLoader).LoadSegment).Return(nil).Build()
			defer loadData.UnPatch()
			loadDeltas := mockey.Mock((*segmentLoader).loadDeltalogs).Return(nil).Build()
			defer loadDeltas.UnPatch()
			readBF := mockey.Mock(packed.ReadFileWithExternalSpec).
				Return(nil, errors.New("worker must not load sealed bloom filters")).Build()
			defer readBF.UnPatch()
			var mu sync.Mutex
			var warnings [][]mlog.Field
			warn := mockey.Mock(mlog.Warn).To(func(logCtx context.Context, msg string, fields ...mlog.Field) {
				if msg == "virtual PK collision detected: two segments share truncated segment ID" {
					assert.Same(t, ctx, logCtx)
					mu.Lock()
					warnings = append(warnings, fields)
					mu.Unlock()
				}
			}).Build()
			defer warn.UnPatch()

			if tc.alreadyLoaded {
				_, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, infos[0])
				require.NoError(t, err)
			}
			loaded, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, infos...)
			require.NoError(t, err)
			if tc.alreadyLoaded {
				require.Len(t, loaded, 1)
			} else {
				require.Len(t, loaded, 2)
			}
			for _, segment := range loaded {
				assert.Nil(t, segment.(*LocalSegment).pkCandidate)
			}
			assert.Zero(t, readBF.Times())
			if tc.wantWarnings {
				assert.ElementsMatch(t, [][]mlog.Field{
					{mlog.Int64("segmentID1", ids[0]), mlog.Int64("segmentID2", ids[1]), mlog.Int64("truncatedID", ids[0]&0xFFFFFFFF)},
					{mlog.Int64("segmentID1", ids[1]), mlog.Int64("segmentID2", ids[0]), mlog.Int64("truncatedID", ids[0]&0xFFFFFFFF)},
				}, warnings)
			} else {
				assert.Empty(t, warnings)
			}
		})
	}
}

func (suite *SegmentLoaderSuite) TestLoadDupDeltaLogs() {
	ctx := context.Background()
	loadInfos := make([]*querypb.SegmentLoadInfo, 0, suite.segmentNum)

	msgLength := 100
	// Load sealed
	for i := 0; i < suite.segmentNum; i++ {
		segmentID := suite.segmentID + int64(i)
		binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
			suite.collectionID,
			suite.partitionID,
			segmentID,
			msgLength,
			suite.schema,
			suite.chunkManager,
		)
		suite.NoError(err)

		// Delete PKs 1, 2
		deltaLogs, err := mock_segcore.SaveDeltaLog(suite.collectionID,
			suite.partitionID,
			segmentID,
			suite.chunkManager,
		)
		suite.NoError(err)

		loadInfos = append(loadInfos, &querypb.SegmentLoadInfo{
			SegmentID:     segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			BinlogPaths:   binlogs,
			Statslogs:     statsLogs,
			Deltalogs:     deltaLogs,
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
	}

	segments, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeGrowing, 0, loadInfos...)
	suite.NoError(err)

	for i, segment := range segments {
		suite.Equal(int64(100-2), segment.RowNum())
		for pk := 0; pk < 100; pk++ {
			if pk == 1 || pk == 2 {
				continue
			}
			lc := storage.NewLocationsCache(storage.NewInt64PrimaryKey(int64(pk)))
			exist := segment.MayPkExist(lc)
			suite.Require().True(exist)
		}

		seg := segment.(*LocalSegment)
		// nothing would happen as the delta logs have been all applied,
		// so the released segment won't cause error
		seg.Release(ctx)
		loadInfos[i].Deltalogs[0].Binlogs[0].TimestampTo--
		err := suite.loader.LoadDeltaLogs(ctx, seg, loadInfos[i])
		suite.NoError(err)
	}
}

// TestLoadDeltaLogsV3PlaceholderSkipsPathRead verifies that for V3 (manifest)
// segments, the pathless Deltalogs summary placeholder in SegmentLoadInfo is
// treated as metadata-only and does NOT trigger the V1 path-based delta
// download loop. The real delta data for V3 segments is loaded via
// NewDeltalogReaderFromManifest instead.
func (suite *SegmentLoaderSuite) TestLoadDeltaLogsV3PlaceholderSkipsPathRead() {
	ctx := context.Background()

	// Load a base segment so we have a concrete LocalSegment to run loadDeltalogs against.
	msgLength := 4
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	segs, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.Require().NoError(err)
	suite.Require().Len(segs, 1)
	segment := segs[0]

	readerCalled := atomic.NewInt32(0)
	manifestCalled := atomic.NewInt32(0)

	patchManifest := mockey.Mock(packed.GetDeltaLogPathsFromManifest).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, stages ...uint32) ([]string, error) {
			manifestCalled.Inc()
			suite.Equal([]uint32{2}, stages, "only the manifest read selects the Talon stage")
			// Return empty paths — no delta data in manifest.
			return nil, nil
		},
	).Build()
	defer patchManifest.UnPatch()

	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			return nil, errors.New("should not be called when manifest has no delta paths")
		},
	).Build()
	defer patchReader.UnPatch()

	v3LoadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		PartitionID:  suite.partitionID,
		CollectionID: suite.collectionID,
		ManifestPath: "/tmp/fake/manifest.json?version=0",
		Deltalogs: []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogID:      1234,
				EntriesNum: 10,
				MemorySize: 1024,
				// LogPath intentionally empty — this is the summary placeholder.
			}},
		}},
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	}

	loader := suite.loader.(*segmentLoader)
	err = loader.loadDeltalogs(ctx, segment, v3LoadInfo)
	suite.NoError(err)
	suite.EqualValues(1, manifestCalled.Load(),
		"GetDeltaLogPathsFromManifest must be called for V3 segments")
	suite.EqualValues(0, readerCalled.Load(),
		"NewDeltalogReader must not be called when manifest returns no paths")
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsExternalRealPKManifestStorageV3DeltasUseFFIReader() {
	ctx := context.Background()

	msgLength := 4
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	segs, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.Require().NoError(err)
	suite.Require().Len(segs, 1)
	segment := segs[0]

	suite.schema.ExternalSource = "s3://source-bucket/snapshots/100/metadata/200.json"
	suite.schema.ExternalSpec = `{"format":"milvus-table"}`
	pkField := GetPkField(suite.schema)
	suite.Require().NotNil(pkField)
	pkField.ExternalField = pkField.GetName()
	suite.Require().NoError(suite.manager.Collection.UpdateSchema(suite.collectionID, suite.schema, 1))

	sourceDeltaPath := "s3://source-bucket/files/insert_log/1/_delta/100"
	manifestPath := packed.MarshalManifestPath("files/insert_log/100/200/300", 1)

	sourceDeltalogsCalled := atomic.NewInt32(0)
	patchSourceDeltalogs := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).To(
		func(gotManifestPath string, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext, stages ...uint32) ([]*datapb.FieldBinlog, error) {
			sourceDeltalogsCalled.Inc()
			suite.Equal([]uint32{2}, stages)
			suite.Equal(manifestPath, gotManifestPath)
			suite.Equal(suite.collectionID, extfs.CollectionID)
			suite.Equal(suite.schema.GetExternalSource(), extfs.Source)
			suite.Equal(suite.schema.GetExternalSpec(), extfs.Spec)
			return []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{
					LogPath:    sourceDeltaPath,
					EntriesNum: 1,
				}},
			}}, nil
		},
	).Build()
	defer patchSourceDeltalogs.UnPatch()

	readerCalled := atomic.NewInt32(0)
	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			suite.Equal(schemapb.DataType_Int64, pkType)
			suite.Equal([]string{sourceDeltaPath}, paths)
			return eofRecordReader{}, nil
		},
	).Build()
	defer patchReader.UnPatch()

	err = suite.loader.(*segmentLoader).loadDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		ManifestPath:  manifestPath,
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})

	suite.NoError(err)
	suite.EqualValues(1, sourceDeltalogsCalled.Load())
	suite.EqualValues(1, readerCalled.Load())
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsExternalRealPKManifestLegacyL0UsesLegacyReader() {
	ctx := context.Background()

	msgLength := 4
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	segs, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.Require().NoError(err)
	suite.Require().Len(segs, 1)
	segment := segs[0]

	suite.schema.ExternalSource = "s3://source-bucket/snapshots/100/metadata/200.json"
	suite.schema.ExternalSpec = `{"format":"milvus-table"}`
	pkField := GetPkField(suite.schema)
	suite.Require().NotNil(pkField)
	pkField.ExternalField = pkField.GetName()
	suite.Require().NoError(suite.manager.Collection.UpdateSchema(suite.collectionID, suite.schema, 1))

	sourceDeltaPath := "s3://source-bucket/files/delta_log/1/2/3/100"
	manifestPath := packed.MarshalManifestPath("files/insert_log/100/200/300", 1)

	patchSourceDeltalogs := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).
		Return([]*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath:    sourceDeltaPath,
				EntriesNum: 1,
			}},
		}}, nil).
		Build()
	defer patchSourceDeltalogs.UnPatch()

	legacyReaderCalled := atomic.NewInt32(0)
	patchReader := mockey.Mock(storage.NewDeltalogReader).
		To(func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			legacyReaderCalled.Inc()
			suite.Equal(schemapb.DataType_Int64, pkType)
			suite.Equal([]string{sourceDeltaPath}, paths)
			return eofRecordReader{}, nil
		}).Build()
	defer patchReader.UnPatch()

	err = suite.loader.(*segmentLoader).loadDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		ManifestPath:  manifestPath,
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})

	suite.NoError(err)
	suite.EqualValues(1, legacyReaderCalled.Load())
}

func TestReadExternalFiles(t *testing.T) {
	storageConfig := &indexpb.StorageConfig{StorageType: "local"}
	extfs := packed.ExternalSpecContext{
		CollectionID: 100,
		Source:       "s3://bucket/source",
		Spec:         `{"format":"milvus-table"}`,
	}
	paths := []string{
		"s3://bucket/source/_delta/1",
		"files/insert_log/100/10/20/_delta/2",
	}

	var gotPaths []string
	var gotExtfs []packed.ExternalSpecContext
	patchRead := mockey.Mock(packed.ReadFileWithExternalSpec).
		To(func(sc *indexpb.StorageConfig, filePath string, ctx packed.ExternalSpecContext) ([]byte, error) {
			assert.Same(t, storageConfig, sc)
			gotPaths = append(gotPaths, filePath)
			gotExtfs = append(gotExtfs, ctx)
			return []byte("delta:" + filePath), nil
		}).Build()
	defer patchRead.UnPatch()

	data, err := readExternalFiles(context.Background(), storageConfig, extfs, paths)

	assert.NoError(t, err)
	assert.Equal(t, paths, gotPaths)
	assert.Equal(t, []packed.ExternalSpecContext{extfs, extfs}, gotExtfs)
	assert.Equal(t, [][]byte{
		[]byte("delta:s3://bucket/source/_delta/1"),
		[]byte("delta:files/insert_log/100/10/20/_delta/2"),
	}, data)
}

func (suite *SegmentLoaderSuite) makeExternalRealPKBFLoadInfo(ctx context.Context) (*querypb.SegmentLoadInfo, []string, []byte) {
	suite.schema.ExternalSource = "s3://bucket/source"
	suite.schema.ExternalSpec = `{"format":"milvus-table"}`
	pkField := GetPkField(suite.schema)

	_, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		10,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)
	suite.Require().Len(statsLogs, 1)
	suite.Require().Len(statsLogs[0].GetBinlogs(), 1)

	localStatsPath := statsLogs[0].GetBinlogs()[0].GetLogPath()
	payload, err := suite.chunkManager.Read(ctx, localStatsPath)
	suite.Require().NoError(err)

	externalStatsPaths := []string{
		fmt.Sprintf("s3://bucket/source/_stats/bloom_filter.%d/1001", pkField.GetFieldID()),
		fmt.Sprintf("s3://bucket/source/_stats/bloom_filter.%d/1002", pkField.GetFieldID()),
	}
	statsLogs[0].FieldID = pkField.GetFieldID()
	statsLogs[0].GetBinlogs()[0].LogPath = externalStatsPaths[0]
	statsLogs[0].GetBinlogs()[0].MemorySize = int64(len(payload))
	statsLogs[0].Binlogs = append(statsLogs[0].GetBinlogs(), &datapb.Binlog{
		LogID:      1002,
		LogPath:    externalStatsPaths[1],
		MemorySize: int64(len(payload)),
	})

	return &querypb.SegmentLoadInfo{
		SegmentID:      suite.segmentID,
		PartitionID:    suite.partitionID,
		CollectionID:   suite.collectionID,
		Statslogs:      statsLogs,
		StorageVersion: storage.StorageV3,
		InsertChannel:  fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	}, externalStatsPaths, payload
}

func (suite *SegmentLoaderSuite) TestLoadBloomFilterSetExternalRealPKUsesExternalStats() {
	ctx := context.Background()
	loadInfo, externalStatsPaths, payload := suite.makeExternalRealPKBFLoadInfo(ctx)

	readCalls := atomic.NewInt32(0)
	var gotPaths []string
	patchRead := mockey.Mock(packed.ReadFileWithExternalSpec).
		To(func(sc *indexpb.StorageConfig, filePath string, extfs packed.ExternalSpecContext) ([]byte, error) {
			readCalls.Inc()
			gotPaths = append(gotPaths, filePath)
			suite.Equal(suite.collectionID, extfs.CollectionID)
			suite.Equal(suite.schema.GetExternalSource(), extfs.Source)
			suite.Equal(suite.schema.GetExternalSpec(), extfs.Spec)
			return payload, nil
		}).Build()
	defer patchRead.UnPatch()

	bfs, err := suite.loader.LoadBloomFilterSet(ctx, suite.collectionID, loadInfo)

	suite.NoError(err)
	suite.Len(bfs, 1)
	suite.EqualValues(2, readCalls.Load())
	suite.Equal(externalStatsPaths, gotPaths)
	suite.True(bfs[0].PkCandidateExist())
	suite.True(bfs[0].MayPkExist(storage.NewLocationsCache(storage.NewInt64PrimaryKey(1))))
}

func (suite *SegmentLoaderSuite) TestLoadBloomFilterSetExternalRealPKIgnoresBloomFilterDisable() {
	paramtable.Get().Save(paramtable.Get().CommonCfg.BloomFilterEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().CommonCfg.BloomFilterEnabled.Key)

	ctx := context.Background()
	loadInfo, externalStatsPaths, payload := suite.makeExternalRealPKBFLoadInfo(ctx)

	readCalls := atomic.NewInt32(0)
	var gotPaths []string
	patchRead := mockey.Mock(packed.ReadFileWithExternalSpec).
		To(func(sc *indexpb.StorageConfig, filePath string, extfs packed.ExternalSpecContext) ([]byte, error) {
			readCalls.Inc()
			gotPaths = append(gotPaths, filePath)
			return payload, nil
		}).Build()
	defer patchRead.UnPatch()

	bfs, err := suite.loader.LoadBloomFilterSet(ctx, suite.collectionID, loadInfo)

	suite.NoError(err)
	suite.Len(bfs, 1)
	suite.EqualValues(2, readCalls.Load())
	suite.Equal(externalStatsPaths, gotPaths)
	suite.True(bfs[0].PkCandidateExist())
	suite.True(bfs[0].MayPkExist(storage.NewLocationsCache(storage.NewInt64PrimaryKey(1))))
}

// TestLoadDeltaLogsV1StillUsesPathRead ensures the skip logic does not break
// the legacy V1 path: when ManifestPath is empty, the path-based delta reader
// is still exercised.
func (suite *SegmentLoaderSuite) TestLoadDeltaLogsV1StillUsesPathRead() {
	ctx := context.Background()

	msgLength := 4
	segment := &deltaLoadTestSegment{id: suite.segmentID, collectionID: suite.collectionID}

	deltaLogs, err := mock_segcore.SaveDeltaLog(suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	readerCalled := atomic.NewInt32(0)
	manifestCalled := atomic.NewInt32(0)

	patchManifest := mockey.Mock(packed.GetDeltaLogPathsFromManifest).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, _ ...uint32) ([]string, error) {
			manifestCalled.Inc()
			return nil, nil
		},
	).Build()
	defer patchManifest.UnPatch()

	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			return nil, io.EOF
		},
	).Build()
	defer patchReader.UnPatch()

	v1LoadInfo := &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		Deltalogs:     deltaLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		// ManifestPath left empty: V1 path.
	}

	loader := suite.loader.(*segmentLoader)
	_ = loader.loadDeltalogs(ctx, segment, v1LoadInfo)
	suite.Greater(readerCalled.Load(), int32(0),
		"NewDeltalogReader must be invoked for V1 segments")
	suite.EqualValues(0, manifestCalled.Load(),
		"GetDeltaLogPathsFromManifest must not be called when ManifestPath is empty")
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsV3ParentLoadsChildManifestDeltas() {
	ctx := context.Background()

	segment := &deltaLoadTestSegment{id: suite.segmentID, collectionID: suite.collectionID}
	parentManifest := `{"ver":1,"base_path":"files/insert_log/1/2/1000"}`
	childManifest := `{"ver":2,"base_path":"files/insert_log/1/2/1001"}`
	calledManifests := make([]string, 0, 2)

	patchManifest := mockey.Mock(packed.GetDeltaLogPathsFromManifest).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, _ ...uint32) ([]string, error) {
			calledManifests = append(calledManifests, manifestPath)
			return nil, nil
		},
	).Build()
	defer patchManifest.UnPatch()

	err := suite.loader.(*segmentLoader).loadDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:          suite.segmentID,
		PartitionID:        suite.partitionID,
		CollectionID:       suite.collectionID,
		ManifestPath:       parentManifest,
		ChildManifestPaths: []string{childManifest},
	})
	suite.NoError(err)
	suite.Equal([]string{parentManifest, childManifest}, calledManifests)
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsLegacyParentLoadsChildManifestDeltas() {
	ctx := context.Background()

	segment := &deltaLoadTestSegment{id: suite.segmentID, collectionID: suite.collectionID}
	legacyReaderCalls := atomic.NewInt32(0)
	childManifestCalls := atomic.NewInt32(0)
	childManifest := `{"ver":3,"base_path":"files/insert_log/1/2/1002"}`

	patchManifest := mockey.Mock(packed.GetDeltaLogPathsFromManifest).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, _ ...uint32) ([]string, error) {
			suite.Equal(childManifest, manifestPath)
			childManifestCalls.Inc()
			return nil, nil
		},
	).Build()
	defer patchManifest.UnPatch()

	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			legacyReaderCalls.Inc()
			return storage.NewLegacyDeltalogReader(context.Background(), &schemapb.FieldSchema{
				FieldID:      0,
				DataType:     pkType,
				IsPrimaryKey: true,
			}, nil, nil)
		},
	).Build()
	defer patchReader.UnPatch()

	err := suite.loader.(*segmentLoader).loadDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		PartitionID:  suite.partitionID,
		CollectionID: suite.collectionID,
		Deltalogs: []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath:    "/tmp/legacy-delta",
				EntriesNum: 1,
			}},
		}},
		ChildManifestPaths: []string{childManifest},
	})
	suite.NoError(err)
	suite.EqualValues(1, legacyReaderCalls.Load())
	suite.EqualValues(1, childManifestCalls.Load())
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsChildManifestReadError() {
	ctx := context.Background()

	segment := &deltaLoadTestSegment{id: suite.segmentID, collectionID: suite.collectionID}
	patchManifest := mockey.Mock(packed.GetDeltaLogPathsFromManifest).Return(nil, errors.New("manifest read failed")).Build()
	defer patchManifest.UnPatch()

	err := suite.loader.(*segmentLoader).loadDeltalogs(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:          suite.segmentID,
		PartitionID:        suite.partitionID,
		CollectionID:       suite.collectionID,
		ChildManifestPaths: []string{`{"ver":1,"base_path":"files/insert_log/1/2/1003"}`},
	})
	suite.Error(err)
	suite.Contains(err.Error(), "manifest read failed")
}

func (suite *SegmentLoaderSuite) setupDeltaResourceGuards(diskCapGiB string, diskUsageRatio float64) func() {
	params := paramtable.Get()
	suite.Require().NoError(params.Save(params.QueryNodeCfg.TieredEvictionEnabled.Key, "false"))
	suite.Require().NoError(params.Save(params.QueryNodeCfg.DiskCapacityLimit.Key, diskCapGiB))
	suite.Require().NoError(params.Save(params.QueryNodeCfg.MaxDiskUsagePercentage.Key, "90"))
	suite.Require().NoError(params.Save(params.QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key, "90"))

	diskCap := params.QueryNodeCfg.DiskCapacityLimit.GetAsInt64()
	patchDiskUsage := mockey.Mock((*diskUsageFetcher).GetDiskUsage).Return(int64(float64(diskCap)*diskUsageRatio), nil).Build()
	patchMemTotal := mockey.Mock(hardware.GetMemoryCount).Return(uint64(1 << 30)).Build()      // 1 GiB
	patchMemUsed := mockey.Mock(hardware.GetUsedMemoryCount).Return(uint64(100 << 20)).Build() // 100 MiB

	return func() {
		patchMemUsed.UnPatch()
		patchMemTotal.UnPatch()
		patchDiskUsage.UnPatch()
		params.Reset(params.QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key)
		params.Reset(params.QueryNodeCfg.MaxDiskUsagePercentage.Key)
		params.Reset(params.QueryNodeCfg.DiskCapacityLimit.Key)
		params.Reset(params.QueryNodeCfg.TieredEvictionEnabled.Key)
	}
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsSkipRequestResourceWhenNoPendingDelta() {
	ctx := context.Background()
	loader := suite.loader.(*segmentLoader)
	cleanup := suite.setupDeltaResourceGuards("1", 0.95) // 1 GiB cap, 95% > 90% threshold
	defer cleanup()

	readerCalled := atomic.NewInt32(0)
	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, _ schemapb.DataType, _ []string, _ ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			return eofRecordReader{}, nil
		},
	).Build()
	defer patchReader.UnPatch()

	// Case 1: empty deltalogs and no manifest -> succeeds even above 90% disk watermark.
	seg := &deltaLoadTestSegment{id: suite.segmentID, collectionID: suite.collectionID, lastDeltaTs: 100}
	err := loader.LoadDeltaLogs(ctx, seg, &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		CollectionID: suite.collectionID,
	})
	suite.NoError(err)
	suite.EqualValues(0, readerCalled.Load())

	// Case 2: all deltalogs already applied (TimestampTo > 0 && TimestampTo < LastDeltaTimestamp) -> succeeds above 90% disk.
	appliedBinlog := &datapb.Binlog{LogPath: "/tmp/applied-delta", TimestampTo: 99, MemorySize: 1024}
	inputDeltalogs := []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{appliedBinlog}}}
	err = loader.LoadDeltaLogs(ctx, seg, &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		CollectionID: suite.collectionID,
		Deltalogs:    inputDeltalogs,
	})
	suite.NoError(err)
	suite.EqualValues(0, readerCalled.Load())
	suite.Len(inputDeltalogs[0].Binlogs, 1, "input deltalogs slice must not be mutated")

	// Case 3: StorageV3 manifest with only a zero-entry marker (non-empty path) -> succeeds above 90% disk.
	manifestCalled := atomic.NewInt32(0)
	patchManifest := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).To(
		func(_ string, _ *indexpb.StorageConfig, _ packed.ExternalSpecContext, _ ...uint32) ([]*datapb.FieldBinlog, error) {
			manifestCalled.Inc()
			return []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{
					LogPath:    "files/insert_log/1/2/1004/_delta/marker",
					EntriesNum: 0,
				}},
			}}, nil
		},
	).Build()
	defer patchManifest.UnPatch()

	err = loader.LoadDeltaLogs(ctx, seg, &querypb.SegmentLoadInfo{
		SegmentID:      suite.segmentID,
		CollectionID:   suite.collectionID,
		StorageVersion: storage.StorageV3,
		ManifestPath:   `{"ver":1,"base_path":"files/insert_log/1/2/1004"}`,
	})
	suite.NoError(err)
	suite.EqualValues(1, manifestCalled.Load())
	suite.EqualValues(0, readerCalled.Load())

	// Case 4: real pending deltalog above 90% disk -> rejected before reading.
	err = loader.LoadDeltaLogs(ctx, seg, &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		CollectionID: suite.collectionID,
		Deltalogs: []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{LogPath: "/tmp/pending-delta", TimestampTo: 100, MemorySize: 1024}},
		}},
	})
	suite.ErrorIs(err, merr.ErrSegmentRequestResourceFailed)
	suite.EqualValues(0, readerCalled.Load())

	// Case 5: child manifest with real delta paths above 90% disk -> rejected before reading.
	patchManifest.UnPatch()
	patchChildManifest := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return(
		[]*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath:    "files/insert_log/1/2/1006/_delta/1",
				EntriesNum: 10,
			}},
		}}, nil,
	).Build()
	defer patchChildManifest.UnPatch()

	err = loader.LoadDeltaLogs(ctx, seg, &querypb.SegmentLoadInfo{
		SegmentID:          suite.segmentID,
		CollectionID:       suite.collectionID,
		ChildManifestPaths: []string{`{"ver":1,"base_path":"files/insert_log/1/2/1006"}`},
	})
	suite.ErrorIs(err, merr.ErrSegmentRequestResourceFailed)
	suite.EqualValues(0, readerCalled.Load())
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsBoundaryTimestampsAndLightweightResourceEstimate() {
	ctx := context.Background()
	loader := suite.loader.(*segmentLoader)
	cleanup := suite.setupDeltaResourceGuards("10", 0) // 10 GiB cap, 0% used
	defer cleanup()

	var readPathSets [][]string
	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, _ schemapb.DataType, paths []string, _ ...storage.RwOption) (storage.RecordReader, error) {
			readPathSets = append(readPathSets, append([]string(nil), paths...))
			return eofRecordReader{}, nil
		},
	).Build()
	defer patchReader.UnPatch()

	seg := &deltaLoadTestSegment{id: suite.segmentID, collectionID: suite.collectionID, lastDeltaTs: 100}
	applied := &datapb.Binlog{LogPath: "/tmp/delta-applied", TimestampTo: 99, MemorySize: 2 << 30}
	equalTs := &datapb.Binlog{LogPath: "/tmp/delta-equal", TimestampTo: 100, MemorySize: 200}
	zeroTs := &datapb.Binlog{LogPath: "/tmp/delta-zero", TimestampTo: 0, MemorySize: 300}
	origBinlogs := []*datapb.Binlog{applied, equalTs, zeroTs}

	fullLoadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		CollectionID: suite.collectionID,
		NumOfRows:    1000000,
		BinlogPaths: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{MemorySize: 2 << 30}},
		}},
		Statslogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{MemorySize: 2 << 30}},
		}},
		Deltalogs: []*datapb.FieldBinlog{{
			FieldID: 0,
			Binlogs: origBinlogs,
		}},
	}

	err := loader.LoadDeltaLogs(ctx, seg, fullLoadInfo)
	suite.NoError(err)
	suite.Len(fullLoadInfo.Deltalogs[0].Binlogs, 3, "input slice must not be modified in place")
	suite.Equal(applied, fullLoadInfo.Deltalogs[0].Binlogs[0])
	suite.Equal([][]string{{"/tmp/delta-equal", "/tmp/delta-zero"}}, readPathSets)

	readPathSets = nil
	err = loader.LoadDeltaLogs(ctx, seg, &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		CollectionID: suite.collectionID,
		Deltalogs: []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{LogPath: "/tmp/delta-huge", TimestampTo: 101, MemorySize: 1 << 30}},
		}},
	})
	suite.ErrorIs(err, merr.ErrSegmentRequestResourceFailed)
	suite.Empty(readPathSets)

	// V1 delta binlogs with MemorySize == 0 and EntriesNum > 0 must fall back
	// to EntriesNum * bytesPerEntry instead of estimating 0 bytes.
	readPathSets = nil
	err = loader.LoadDeltaLogs(ctx, seg, &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		CollectionID: suite.collectionID,
		Deltalogs: []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{LogPath: "/tmp/delta-huge-entries", TimestampTo: 101, EntriesNum: 1 << 26}},
		}},
	})
	suite.ErrorIs(err, merr.ErrSegmentRequestResourceFailed)
	suite.Empty(readPathSets)
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsManifestResourceEstimateUsesDeltaSizeOnly() {
	ctx := context.Background()
	loader := suite.loader.(*segmentLoader)
	cleanup := suite.setupDeltaResourceGuards("10", 0) // 10 GiB cap, 0% used
	defer cleanup()

	manifestCalled := atomic.NewInt32(0)
	var manifestBinlogs []*datapb.Binlog
	patchManifest := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).To(
		func(manifestPath string, _ *indexpb.StorageConfig, _ packed.ExternalSpecContext, _ ...uint32) ([]*datapb.FieldBinlog, error) {
			manifestCalled.Inc()
			return []*datapb.FieldBinlog{{Binlogs: manifestBinlogs}}, nil
		},
	).Build()
	defer patchManifest.UnPatch()

	var readPathSets [][]string
	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, _ schemapb.DataType, paths []string, _ ...storage.RwOption) (storage.RecordReader, error) {
			readPathSets = append(readPathSets, append([]string(nil), paths...))
			return eofRecordReader{}, nil
		},
	).Build()
	defer patchReader.UnPatch()

	seg := &deltaLoadTestSegment{id: suite.segmentID, collectionID: suite.collectionID}
	parentManifest := `{"ver":1,"base_path":"files/insert_log/1/2/1005"}`
	parentDelta1 := parentManifest + "/_delta/1"
	parentDelta2 := parentManifest + "/_delta/2"
	manifestBinlogs = []*datapb.Binlog{{LogPath: parentDelta1, EntriesNum: 100}}

	v3LoadInfo := &querypb.SegmentLoadInfo{
		SegmentID:      suite.segmentID,
		CollectionID:   suite.collectionID,
		StorageVersion: storage.StorageV3,
		ManifestPath:   parentManifest,
		NumOfRows:      1000000,
		Stats: &datapb.Statistics{
			InsertBinlogSize: 2 << 30,
			DeltaBinlogSize:  4096,
			LoadResource: &datapb.LoadResourceStatistics{
				ColumnGroups: []*datapb.ColumnGroupStatistics{{
					GroupId:    0,
					FieldIds:   []int64{100, 101},
					MemorySize: 2 << 30,
				}},
			},
		},
	}

	err := loader.LoadDeltaLogs(ctx, seg, v3LoadInfo)
	suite.NoError(err)
	suite.EqualValues(1, manifestCalled.Load(), "manifest must only be read once across resource check and delta load")
	suite.Equal([][]string{{parentDelta1}}, readPathSets)

	readPathSets = nil
	v3LoadInfo.Stats.DeltaBinlogSize = 1 << 30
	err = loader.LoadDeltaLogs(ctx, seg, v3LoadInfo)
	suite.ErrorIs(err, merr.ErrSegmentRequestResourceFailed)
	suite.Empty(readPathSets)

	// Parent V3 manifest without Stats/Deltalogs (e.g. virtual-PK milvus-table) must estimate
	// memory from decoded manifest EntriesNum instead of 0 bytes or whole-segment BinlogPaths.
	readPathSets = nil
	manifestBinlogs = []*datapb.Binlog{{LogPath: parentDelta1, EntriesNum: 100}}
	err = loader.LoadDeltaLogs(ctx, seg, &querypb.SegmentLoadInfo{
		SegmentID:      suite.segmentID,
		CollectionID:   suite.collectionID,
		StorageVersion: storage.StorageV3,
		ManifestPath:   parentManifest,
		BinlogPaths: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{MemorySize: 2 << 30}},
		}},
	})
	suite.NoError(err)
	suite.Equal([][]string{{parentDelta1}}, readPathSets)

	readPathSets = nil
	manifestBinlogs = []*datapb.Binlog{{LogPath: parentDelta1, EntriesNum: 60_000_000}}
	err = loader.LoadDeltaLogs(ctx, seg, &querypb.SegmentLoadInfo{
		SegmentID:      suite.segmentID,
		CollectionID:   suite.collectionID,
		StorageVersion: storage.StorageV3,
		ManifestPath:   parentManifest,
	})
	suite.ErrorIs(err, merr.ErrSegmentRequestResourceFailed)
	suite.Empty(readPathSets)

	// Parent V3 manifest without Stats carrying partial legacy Deltalogs (only small file A)
	// must still account for manifest-only file B by EntriesNum and reject before reading.
	readPathSets = nil
	manifestBinlogs = []*datapb.Binlog{
		{LogPath: parentDelta1, EntriesNum: 10},
		{LogPath: parentDelta2, EntriesNum: 60_000_000},
	}
	err = loader.LoadDeltaLogs(ctx, seg, &querypb.SegmentLoadInfo{
		SegmentID:      suite.segmentID,
		CollectionID:   suite.collectionID,
		StorageVersion: storage.StorageV3,
		ManifestPath:   parentManifest,
		Deltalogs: []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{LogPath: parentDelta1, MemorySize: 1024}},
		}},
	})
	suite.ErrorIs(err, merr.ErrSegmentRequestResourceFailed)
	suite.Empty(readPathSets)

	// Child V3 manifest must account for its own memory from EntriesNum even when disk has headroom
	// and parent has no deletes.
	readPathSets = nil
	childManifest := `{"ver":1,"base_path":"files/insert_log/1/2/1006"}`
	manifestBinlogs = []*datapb.Binlog{{LogPath: childManifest + "/_delta/1", EntriesNum: 60_000_000}}
	err = loader.LoadDeltaLogs(ctx, seg, &querypb.SegmentLoadInfo{
		SegmentID:          suite.segmentID,
		CollectionID:       suite.collectionID,
		ChildManifestPaths: []string{childManifest},
	})
	suite.ErrorIs(err, merr.ErrSegmentRequestResourceFailed)
	suite.Empty(readPathSets)

	// Long VarChar primary keys (max_length=1024) must scale entry estimate by schema max_length
	// rather than a fixed small constant. 500k entries * 1048B * 2 > 821 MiB headroom.
	readPathSets = nil
	pkField := GetPkField(suite.schema)
	suite.Require().NotNil(pkField)
	pkField.DataType = schemapb.DataType_VarChar
	pkField.TypeParams = append(pkField.TypeParams, &commonpb.KeyValuePair{Key: common.MaxLengthKey, Value: "1024"})
	suite.Require().NoError(suite.manager.Collection.UpdateSchema(suite.collectionID, suite.schema, 1))

	manifestBinlogs = []*datapb.Binlog{{LogPath: parentDelta1, EntriesNum: 500_000}}
	err = loader.LoadDeltaLogs(ctx, seg, &querypb.SegmentLoadInfo{
		SegmentID:      suite.segmentID,
		CollectionID:   suite.collectionID,
		StorageVersion: storage.StorageV3,
		ManifestPath:   parentManifest,
	})
	suite.ErrorIs(err, merr.ErrSegmentRequestResourceFailed)
	suite.Empty(readPathSets)
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsExternalRealPKManifestEstimatesMemoryFromEntries() {
	ctx := context.Background()
	loader := suite.loader.(*segmentLoader)
	cleanup := suite.setupDeltaResourceGuards("10", 0) // 10 GiB cap, 0% used
	defer cleanup()

	suite.schema.ExternalSource = "s3://source-bucket/snapshots/100/metadata/200.json"
	suite.schema.ExternalSpec = `{"format":"milvus-table"}`
	pkField := GetPkField(suite.schema)
	suite.Require().NotNil(pkField)
	pkField.ExternalField = pkField.GetName()
	suite.Require().NoError(suite.manager.Collection.UpdateSchema(suite.collectionID, suite.schema, 1))

	manifestPath := packed.MarshalManifestPath("files/insert_log/100/200/300", 1)
	sourceDeltaPath := "s3://source-bucket/files/insert_log/1/_delta/100"
	patchSourceDeltalogs := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return(
		[]*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath:    sourceDeltaPath,
				EntriesNum: 60_000_000, // MemorySize intentionally 0, matching packed decoder output.
			}},
		}}, nil,
	).Build()
	defer patchSourceDeltalogs.UnPatch()

	readerCalled := atomic.NewInt32(0)
	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, _ schemapb.DataType, _ []string, _ ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			return eofRecordReader{}, nil
		},
	).Build()
	defer patchReader.UnPatch()

	seg := &deltaLoadTestSegment{id: suite.segmentID, collectionID: suite.collectionID}
	err := loader.LoadDeltaLogs(ctx, seg, &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		CollectionID: suite.collectionID,
		ManifestPath: manifestPath,
	})
	suite.ErrorIs(err, merr.ErrSegmentRequestResourceFailed)
	suite.EqualValues(0, readerCalled.Load())
}

func (suite *SegmentLoaderSuite) TestLoadWithMmap() {
	key := paramtable.Get().QueryNodeCfg.MmapDirPath.Key
	paramtable.Get().Save(key, "/tmp/mmap-test")
	defer paramtable.Get().Reset(key)
	ctx := context.Background()

	collection := suite.manager.Collection.Get(suite.collectionID)
	for _, field := range collection.Schema().GetFields() {
		field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{
			Key:   common.MmapEnabledKey,
			Value: "true",
		})
	}

	msgLength := 100
	// Load sealed
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.NoError(err)

	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.NoError(err)
}

func (suite *SegmentLoaderSuite) TestRunOutMemory() {
	ctx := context.Background()
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key, "0")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key)

	msgLength := 4

	// Load sealed
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.NoError(err)

	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	// TODO: this case should be fixed!
	// currently the binlog size is all zero, this expected error is triggered by interim index usage calculation instead of binlog size
	if !paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool() {
		suite.Error(err)
	}

	// Load growing
	binlogs, statsLogs, err = mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID+1,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.NoError(err)

	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeGrowing, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID + 1,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	if !paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool() {
		suite.Error(err)
	}

	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapDirPath.Key, "./mmap")
	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	if !paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool() {
		suite.Error(err)
	}
	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeGrowing, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID + 1,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	if !paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool() {
		suite.Error(err)
	}
}

type SegmentLoaderDetailSuite struct {
	suite.Suite

	loader  *segmentLoader
	manager *Manager

	rootPath     string
	chunkManager storage.ChunkManager

	// Data
	collectionID int64
	partitionID  int64
	segmentID    int64
	schema       *schemapb.CollectionSchema
	segmentNum   int
}

func (suite *SegmentLoaderDetailSuite) SetupSuite() {
	paramtable.Init()
	suite.rootPath = suite.T().Name()
	suite.collectionID = rand.Int63()
	suite.partitionID = rand.Int63()
	suite.segmentID = rand.Int63()
	suite.segmentNum = 5
	suite.schema = mock_segcore.GenTestCollectionSchema("test", schemapb.DataType_Int64, false)
}

func (suite *SegmentLoaderDetailSuite) SetupTest() {
	// Dependencies
	suite.manager = NewManager()

	ctx := context.Background()
	chunkManagerFactory := storage.NewTestChunkManagerFactory(paramtable.Get(), suite.rootPath)
	suite.chunkManager, _ = chunkManagerFactory.NewPersistentStorageChunkManager(ctx)
	suite.loader = NewLoader(ctx, suite.manager, suite.chunkManager)
	initcore.InitRemoteChunkManager(paramtable.Get())

	// Data
	schema := mock_segcore.GenTestCollectionSchema("test", schemapb.DataType_Int64, false)

	indexMeta := mock_segcore.GenTestIndexMeta(suite.collectionID, schema)
	loadMeta := &querypb.LoadMetaInfo{
		LoadType:     querypb.LoadType_LoadCollection,
		CollectionID: suite.collectionID,
		PartitionIDs: []int64{suite.partitionID},
	}

	suite.Require().NoError(suite.manager.Collection.PutOrRef(suite.collectionID, schema, indexMeta, loadMeta))
}

func (suite *SegmentLoaderDetailSuite) TestWaitSegmentLoadDone() {
	suite.Run("wait_success", func() {
		infos := suite.loader.prepare(context.Background(), SegmentTypeSealed, &querypb.SegmentLoadInfo{
			SegmentID:     suite.segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			NumOfRows:     100,
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
		go func() {
			<-time.After(time.Second)
			suite.loader.notifyLoadFinish(infos...)
		}()

		err := suite.loader.waitSegmentLoadDone(context.Background(), SegmentTypeSealed, []int64{suite.segmentID}, 0)
		suite.NoError(err)
	})

	suite.Run("wait_failure", func() {
		suite.SetupTest()

		infos := suite.loader.prepare(context.Background(), SegmentTypeSealed, &querypb.SegmentLoadInfo{
			SegmentID:     suite.segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			NumOfRows:     100,
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
		go func() {
			<-time.After(time.Second)
			suite.loader.unregister(infos...)
		}()

		err := suite.loader.waitSegmentLoadDone(context.Background(), SegmentTypeSealed, []int64{suite.segmentID}, 0)
		suite.Error(err)
	})

	suite.Run("wait_timeout", func() {
		suite.SetupTest()

		suite.loader.prepare(context.Background(), SegmentTypeSealed, &querypb.SegmentLoadInfo{
			SegmentID:     suite.segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			NumOfRows:     100,
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := suite.loader.waitSegmentLoadDone(ctx, SegmentTypeSealed, []int64{suite.segmentID}, 0)
		suite.Error(err)
		suite.True(merr.IsCanceledOrTimeout(err))
	})

	suite.Run("wait_completed_before_wait", func() {
		suite.SetupTest()

		infos := suite.loader.prepare(context.Background(), SegmentTypeSealed, &querypb.SegmentLoadInfo{
			SegmentID:     suite.segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			NumOfRows:     100,
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})

		suite.loader.notifyLoadFinish(infos...)

		err := suite.loader.waitSegmentLoadDone(context.Background(), SegmentTypeSealed, []int64{suite.segmentID}, 0)
		suite.NoError(err)
	})

	suite.Run("wait_concurrent_waiters_all_woken", func() {
		suite.SetupTest()

		infos := suite.loader.prepare(context.Background(), SegmentTypeSealed, &querypb.SegmentLoadInfo{
			SegmentID:     suite.segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			NumOfRows:     100,
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})

		const waiters = 16
		results := make(chan error, waiters)
		start := make(chan struct{})
		for i := 0; i < waiters; i++ {
			go func() {
				<-start
				results <- suite.loader.waitSegmentLoadDone(context.Background(), SegmentTypeSealed, []int64{suite.segmentID}, 0)
			}()
		}
		close(start)
		time.Sleep(200 * time.Millisecond)

		suite.loader.notifyLoadFinish(infos...)

		for i := 0; i < waiters; i++ {
			suite.NoError(<-results)
		}
	})
}

func TestSegmentLoaderPrepareLoadsWhenSegmentIsNotActive(t *testing.T) {
	segmentID := rand.Int63()
	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:     segmentID,
		PartitionID:   rand.Int63(),
		CollectionID:  rand.Int63(),
		NumOfRows:     100,
		InsertChannel: "by-dev-rootcoord-dml_0_1v0",
	}
	segMgr := &segmentManager{}
	getWithTypeCalled := atomic.NewInt32(0)
	patchGetWithType := mockey.Mock(mockey.GetMethod(segMgr, "GetWithType")).
		To(func(segmentID typeutil.UniqueID, typ SegmentType) Segment {
			getWithTypeCalled.Inc()
			assert.EqualValues(t, loadInfo.GetSegmentID(), segmentID)
			assert.Equal(t, SegmentTypeGrowing, typ)
			return nil
		}).
		Build()
	defer patchGetWithType.UnPatch()

	loader := &segmentLoader{
		manager: &Manager{
			Segment: segMgr,
		},
		loadingSegments: typeutil.NewConcurrentMap[int64, *loadResult](),
	}

	infos := loader.prepare(context.Background(), SegmentTypeGrowing, loadInfo)

	assert.Len(t, infos, 1)
	assert.Equal(t, segmentID, infos[0].GetSegmentID())
	assert.True(t, loader.loadingSegments.Contain(segmentID))
	assert.EqualValues(t, 1, getWithTypeCalled.Load())
}

func TestConfigureUseTakeForOutput(t *testing.T) {
	paramtable.Init()
	internalKey := paramtable.Get().QueryNodeCfg.InternalCollectionUseTakeForOutput.Key
	externalKey := paramtable.Get().QueryNodeCfg.ExternalCollectionUseTakeForOutput.Key
	paramtable.Get().Reset(internalKey)
	paramtable.Get().Reset(externalKey)
	defer paramtable.Get().Reset(internalKey)
	defer paramtable.Get().Reset(externalKey)

	t.Run("nil load info", func(t *testing.T) {
		assert.NotPanics(t, func() {
			configureUseTakeForOutput(nil, &schemapb.CollectionSchema{})
		})
	})

	t.Run("internal collection disabled by default", func(t *testing.T) {
		loadInfo := &querypb.SegmentLoadInfo{}
		configureUseTakeForOutput(loadInfo, &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64}},
		})
		assert.False(t, loadInfo.GetUseTakeForOutput())
	})

	t.Run("internal collection uses internal switch", func(t *testing.T) {
		paramtable.Get().Save(internalKey, "true")
		defer paramtable.Get().Reset(internalKey)

		loadInfo := &querypb.SegmentLoadInfo{}
		configureUseTakeForOutput(loadInfo, &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64}},
		})
		assert.True(t, loadInfo.GetUseTakeForOutput())
	})

	t.Run("external collection uses external switch", func(t *testing.T) {
		paramtable.Get().Save(externalKey, "false")
		defer paramtable.Get().Reset(externalKey)

		loadInfo := &querypb.SegmentLoadInfo{}
		configureUseTakeForOutput(loadInfo, &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "id"}},
		})
		assert.False(t, loadInfo.GetUseTakeForOutput())
	})
}

func (suite *SegmentLoaderDetailSuite) TestRequestResource() {
	suite.Run("out_of_memory_zero_info", func() {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key, "0")
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key)

		_, err := suite.loader.requestResource(context.Background())
		suite.NoError(err)
	})

	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    100,
		CollectionID: suite.collectionID,
		Level:        datapb.SegmentLevel_L0,
		Deltalogs: []*datapb.FieldBinlog{
			{
				Binlogs: []*datapb.Binlog{
					{LogSize: 10000, MemorySize: 10000},
					{LogSize: 12000, MemorySize: 12000},
				},
			},
		},
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	}

	suite.Run("l0_segment_deltalog", func() {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.DeltaDataExpansionRate.Key, "50")
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.DeltaDataExpansionRate.Key)

		resource, err := suite.loader.requestResource(context.Background(), loadInfo)

		suite.NoError(err)
		suite.EqualValues(1100000, resource.Resource.MemorySize)
	})

	suite.Run("commits_estimated_resource", func() {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.DeltaDataExpansionRate.Key, "2")
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.DeltaDataExpansionRate.Key)

		patchUsedMemory := mockey.Mock(hardware.GetUsedMemoryCount).To(func() uint64 {
			return 100
		}).Build()
		defer patchUsedMemory.UnPatch()
		patchTotalMemory := mockey.Mock(hardware.GetMemoryCount).To(func() uint64 {
			return 1024 * 1024 * 1024
		}).Build()
		defer patchTotalMemory.UnPatch()
		patchCPU := mockey.Mock(hardware.GetCPUNum).To(func() int {
			return 8
		}).Build()
		defer patchCPU.UnPatch()

		suite.loader.duf.usage.Store(200)
		suite.loader.committedResource = LoadResource{
			MemorySize: 10,
			DiskSize:   20,
		}

		resource, err := suite.loader.requestResource(context.Background(), loadInfo)

		suite.NoError(err)
		suite.EqualValues(44000, resource.Resource.MemorySize)
		suite.EqualValues(10, resource.CommittedResource.MemorySize)
		suite.EqualValues(20, resource.CommittedResource.DiskSize)
		suite.Equal(1, resource.ConcurrencyLevel)
		suite.EqualValues(44010, suite.loader.committedResource.MemorySize)
		suite.EqualValues(20, suite.loader.committedResource.DiskSize)
	})

	suite.Run("estimate_failed", func() {
		invalidCollectionID := suite.collectionID + 1
		invalidSchema := &schemapb.CollectionSchema{
			Name: "invalid",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 100, Name: "duplicated", DataType: schemapb.DataType_Int64},
			},
		}
		originalCollectionManager := suite.manager.Collection
		collectionManager := NewMockCollectionManager(suite.T())
		collectionManager.EXPECT().Get(invalidCollectionID).
			Return(NewCollectionWithoutSegcoreForTest(invalidCollectionID, invalidSchema))
		suite.manager.Collection = collectionManager
		defer func() {
			suite.manager.Collection = originalCollectionManager
		}()

		_, err := suite.loader.requestResource(context.Background(), &querypb.SegmentLoadInfo{
			SegmentID:    101,
			CollectionID: invalidCollectionID,
		})

		suite.Error(err)
	})
}

func (suite *SegmentLoaderDetailSuite) TestEstimateSegmentLoadingResourceUsage() {
	ctx := context.Background()

	emptyUsage, maxSegmentSize, err := suite.loader.estimateSegmentLoadingResourceUsage(ctx)
	suite.NoError(err)
	suite.Zero(emptyUsage.MemorySize)
	suite.Zero(emptyUsage.DiskSize)
	suite.Zero(maxSegmentSize)

	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.DeltaDataExpansionRate.Key, "2")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.DeltaDataExpansionRate.Key)

	loadInfo1 := &querypb.SegmentLoadInfo{
		SegmentID:    100,
		CollectionID: suite.collectionID,
		Level:        datapb.SegmentLevel_L0,
		Deltalogs: []*datapb.FieldBinlog{
			{
				Binlogs: []*datapb.Binlog{
					{LogSize: 10, MemorySize: 10},
				},
			},
		},
	}
	loadInfo2 := &querypb.SegmentLoadInfo{
		SegmentID:    101,
		CollectionID: suite.collectionID,
		Level:        datapb.SegmentLevel_L0,
		Deltalogs: []*datapb.FieldBinlog{
			{
				Binlogs: []*datapb.Binlog{
					{LogSize: 30, MemorySize: 30},
				},
			},
		},
	}

	usage, maxSegmentSize, err := suite.loader.estimateSegmentLoadingResourceUsage(ctx, loadInfo1, loadInfo2)

	suite.NoError(err)
	suite.EqualValues(80, usage.MemorySize)
	suite.Zero(usage.DiskSize)
	suite.Zero(usage.MmapFieldCount)
	suite.Empty(usage.FieldGpuMemorySize)
	suite.EqualValues(60, maxSegmentSize)
}

func (suite *SegmentLoaderDetailSuite) TestCheckLoadingResourceWithGpuLimit() {
	ctx := context.Background()
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.Key)

	patchGpu := mockey.Mock(hardware.GetAllGPUMemoryInfo).To(func() ([]hardware.GPUMemoryInfo, error) {
		return []hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 100}}, nil
	}).Build()
	defer patchGpu.UnPatch()

	err := suite.loader.checkLoadingResource(ctx, mlog.With(), &ResourceUsage{
		MemorySize:         10,
		FieldGpuMemorySize: []uint64{100},
	}, 10, 1000, 100, 0)

	suite.Error(err)
	suite.True(errors.Is(err, merr.ErrSegmentRequestResourceFailed))
}

func (suite *SegmentLoaderDetailSuite) TestCheckLoadingResourceWithTieredGpuLimit() {
	ctx := context.Background()
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.Key)

	patchGpu := mockey.Mock(hardware.GetAllGPUMemoryInfo).To(func() ([]hardware.GPUMemoryInfo, error) {
		return []hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 100}}, nil
	}).Build()
	defer patchGpu.UnPatch()

	err := suite.loader.checkLoadingResource(ctx, mlog.With(), &ResourceUsage{
		MemorySize:         10,
		DiskSize:           10,
		FieldGpuMemorySize: []uint64{100},
	}, 10, 1000, 100, 0)

	suite.Error(err)
	suite.True(errors.Is(err, merr.ErrSegmentRequestResourceFailed))
}

func (suite *SegmentLoaderDetailSuite) TestCheckLoadingResourceWithDiskLimit() {
	ctx := context.Background()

	// Save original value and restore after test
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.Key, "1") // 1MB
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.Key)

	// Set disk usage threshold
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.Key, "0.8") // 80% threshold
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.Key)

	// set mmap, trigger dist cost
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	// Create a test segment that would exceed the disk limit
	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		PartitionID:  suite.partitionID,
		CollectionID: suite.collectionID,
		NumOfRows:    1000,
		BinlogPaths: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						LogPath:    "test_path",
						LogSize:    1024 * 1024 * 1024 * 2, // 2GB
						MemorySize: 1024 * 1024 * 1024 * 4,
					},
				},
			},
			{
				FieldID: 105,
				Binlogs: []*datapb.Binlog{
					{
						LogPath:    "test_path",
						LogSize:    1024 * 1024 * 1024 * 2, // 2GB
						MemorySize: 1024 * 1024 * 1024 * 4,
					},
				},
			},
		},
	}

	memUsage := uint64(100 * 1024 * 1024)  // 100MB
	totalMem := uint64(1024 * 1024 * 1024) // 1GB
	localDiskUsage := int64(100 * 1024)    // 100KB

	loadingUsage, maxSegmentSize, err := suite.loader.estimateSegmentLoadingResourceUsage(ctx, loadInfo)
	suite.NoError(err)

	err = suite.loader.checkLoadingResource(ctx, mlog.With(), loadingUsage, maxSegmentSize, totalMem, memUsage, localDiskUsage)
	suite.Error(err)
	suite.True(errors.Is(err, merr.ErrSegmentRequestResourceFailed))
}

func (suite *SegmentLoaderDetailSuite) TestCheckLoadingResourceWithMemoryLimit() {
	ctx := context.Background()

	// Create a test segment that would exceed the memory limit
	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		PartitionID:  suite.partitionID,
		CollectionID: suite.collectionID,
		NumOfRows:    1000,
		BinlogPaths: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						LogPath:    "test_path",
						LogSize:    1024 * 1024,       // 1MB
						MemorySize: 1024 * 1024 * 900, // 900MB
					},
				},
			},
		},
	}

	memUsage := uint64(100 * 1024 * 1024)  // 100MB
	totalMem := uint64(1024 * 1024 * 1024) // 1GB
	localDiskUsage := int64(100 * 1024)    // 100KB

	// Set memory threshold to 80%
	paramtable.Get().Save("queryNode.overloadedMemoryThresholdPercentage", "0.8")
	defer paramtable.Get().Reset("queryNode.overloadedMemoryThresholdPercentage")

	loadingUsage, maxSegmentSize, err := suite.loader.estimateSegmentLoadingResourceUsage(ctx, loadInfo)
	suite.NoError(err)

	err = suite.loader.checkLoadingResource(ctx, mlog.With(), loadingUsage, maxSegmentSize, totalMem, memUsage, localDiskUsage)
	suite.Error(err)
	suite.True(errors.Is(err, merr.ErrSegmentRequestResourceFailed))
}

func (suite *SegmentLoaderDetailSuite) TestCheckSegmentGpuMemSizeWithBatchedEstimates() {
	patch := mockey.Mock(hardware.GetAllGPUMemoryInfo).To(func() ([]hardware.GPUMemoryInfo, error) {
		return []hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 100}}, nil
	}).Build()
	defer patch.UnPatch()

	err := checkSegmentGpuMemSize([]uint64{30, 30, 30}, 1.0)
	suite.NoError(err)
}

// SegmentLoaderTextIndexEstimateSuite tests resource estimation for text index (TextStatsLogs).
// These tests directly call estimateLoadingResourceUsageOfSegment and
// estimateLogicalResourceUsageOfSegment to verify that TextStatsLogs are correctly
// accounted for in both physical loading and logical resource estimates.
type SegmentLoaderTextIndexEstimateSuite struct {
	suite.Suite
	schema *schemapb.CollectionSchema
}

func (suite *SegmentLoaderTextIndexEstimateSuite) SetupSuite() {
	paramtable.Init()
	// Minimal schema: just a PK field + one VarChar field; no need for full schema
	// since text stats estimation only iterates loadInfo.GetTextStatsLogs() directly.
	suite.schema = &schemapb.CollectionSchema{
		Name: "test_text_estimate",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
			{FieldID: 102, Name: "text2", DataType: schemapb.DataType_VarChar},
		},
	}
}

// baseLoadInfo returns a minimal SegmentLoadInfo with the given TextStatsLogs.
func (suite *SegmentLoaderTextIndexEstimateSuite) baseLoadInfo(textStats map[int64]*datapb.TextIndexStats) *querypb.SegmentLoadInfo {
	return &querypb.SegmentLoadInfo{
		SegmentID:     1,
		PartitionID:   2,
		CollectionID:  3,
		NumOfRows:     100,
		TextStatsLogs: textStats,
	}
}

func expectedTantivyValidityBitmapBytes(numRows int64) uint64 {
	if numRows <= 0 {
		return 0
	}
	return ((uint64(numRows)-1)/64 + 1) * 8
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLoadingEstimate_NonMmap_NoTieredEviction() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(50 * 1024 * 1024) // 50 MB
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:       false,
		textIndexExpansionFactor:    1.0,
		deltaDataExpansionFactor:    2.0,
		jsonKeyStatsExpansionFactor: 1.0,
	}
	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	expectedMemorySize := uint64(textIndexSize) + expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(expectedMemorySize, usage.MemorySize, "non-mmap text index files and validity bitmap must be counted in memory")
	suite.EqualValues(0, usage.DiskSize, "non-mmap text index must not be counted in disk")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLoadingEstimate_Mmap_NoTieredEviction() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(50 * 1024 * 1024) // 50 MB
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:       false,
		textIndexExpansionFactor:    1.0,
		deltaDataExpansionFactor:    2.0,
		jsonKeyStatsExpansionFactor: 1.0,
	}
	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows()), usage.MemorySize, "mmap text index validity bitmap must be counted in memory")
	suite.EqualValues(textIndexSize, usage.DiskSize, "mmap text index must be counted in disk")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLoadingEstimate_TieredEvictionEnabled_TextIndexSkipped() {
	// When tiered eviction is enabled the caching layer manages text indexes,
	// so they must NOT be added to the physical loading estimate.
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(50 * 1024 * 1024)
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:    true,
		textIndexExpansionFactor: 1.0,
		deltaDataExpansionFactor: 2.0,
	}
	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(0, usage.MemorySize, "text index must be skipped when tiered eviction is enabled")
	suite.EqualValues(0, usage.DiskSize)
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLoadingEstimate_MultipleTextFields() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const size1 = int64(30 * 1024 * 1024) // 30 MB
	const size2 = int64(20 * 1024 * 1024) // 20 MB
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: size1},
		102: {FieldID: 102, MemorySize: size2},
	})
	loadInfo.NumOfRows = 65

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:    false,
		textIndexExpansionFactor: 1.0,
		deltaDataExpansionFactor: 2.0,
	}
	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	validityBitmapBytes := expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(uint64(size1+size2)+2*validityBitmapBytes, usage.MemorySize, "each text field must include its word-aligned validity bitmap")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLoadingEstimate_ExpansionFactor() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(40 * 1024 * 1024) // 40 MB
	const expansionFactor = 1.5
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:    false,
		textIndexExpansionFactor: expansionFactor,
		deltaDataExpansionFactor: 2.0,
	}
	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	expected := uint64(float64(textIndexSize)*expansionFactor) + expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(expected, usage.MemorySize, "expansion factor must apply only to text index file bytes")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLoadingEstimate_EmptyTextStats_NoContribution() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	loadInfo := suite.baseLoadInfo(nil) // no TextStatsLogs
	factor := resourceEstimateFactor{
		TieredEvictionEnabled:    false,
		textIndexExpansionFactor: 1.0,
		deltaDataExpansionFactor: 2.0,
	}
	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(0, usage.MemorySize)
	suite.EqualValues(0, usage.DiskSize)
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLoadingEstimate_Mmap_TieredEvictionEnabled_TextIndexSkipped() {
	// When tiered eviction is enabled, text index is managed by caching layer
	// regardless of mmap setting — must NOT appear in physical loading estimate.
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(50 * 1024 * 1024)
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:    true,
		textIndexExpansionFactor: 1.0,
		deltaDataExpansionFactor: 2.0,
	}
	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(0, usage.MemorySize, "text index must be skipped when tiered eviction is enabled (mmap)")
	suite.EqualValues(0, usage.DiskSize, "text index must be skipped when tiered eviction is enabled (mmap)")
}

// --- estimateLogicalResourceUsageOfSegment tests ---

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_NonMmap_EvictableMemory() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(60 * 1024 * 1024) // 60 MB
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:           true,
		textIndexExpansionFactor:        1.0,
		deltaDataExpansionFactor:        2.0,
		TieredEvictableMemoryCacheRatio: 1.0, // 100% of evictable memory is counted
		TieredEvictableDiskCacheRatio:   1.0,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	expectedMemorySize := uint64(textIndexSize) + expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(expectedMemorySize, usage.MemorySize, "non-mmap text index files and validity bitmap must be in evictable memory")
	suite.EqualValues(0, usage.DiskSize)
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_Mmap_EvictableDisk() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(60 * 1024 * 1024) // 60 MB
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:           true,
		textIndexExpansionFactor:        1.0,
		deltaDataExpansionFactor:        2.0,
		TieredEvictableMemoryCacheRatio: 1.0,
		TieredEvictableDiskCacheRatio:   1.0,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows()), usage.MemorySize, "mmap text index validity bitmap must be in evictable memory")
	suite.EqualValues(textIndexSize, usage.DiskSize, "mmap text index must be in evictable disk")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_CacheRatioApplied() {
	// Verify TieredEvictableMemoryCacheRatio is applied to the evictable text index size.
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(100 * 1024 * 1024) // 100 MB
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	const cacheRatio = 0.5
	factor := resourceEstimateFactor{
		TieredEvictionEnabled:           true,
		textIndexExpansionFactor:        1.0,
		deltaDataExpansionFactor:        2.0,
		TieredEvictableMemoryCacheRatio: cacheRatio,
		TieredEvictableDiskCacheRatio:   1.0,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	evictableMemorySize := uint64(textIndexSize) + expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	expected := uint64(float64(evictableMemorySize) * cacheRatio)
	suite.EqualValues(expected, usage.MemorySize, "cache ratio must be applied to evictable text index files and validity bitmap")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_EmptyTextStats_NoContribution() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	loadInfo := suite.baseLoadInfo(nil) // no TextStatsLogs
	factor := resourceEstimateFactor{
		TieredEvictionEnabled:           true,
		textIndexExpansionFactor:        1.0,
		deltaDataExpansionFactor:        2.0,
		TieredEvictableMemoryCacheRatio: 1.0,
		TieredEvictableDiskCacheRatio:   1.0,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(0, usage.MemorySize)
	suite.EqualValues(0, usage.DiskSize)
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_MultipleTextFields() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const size1 = int64(30 * 1024 * 1024)
	const size2 = int64(20 * 1024 * 1024)
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: size1},
		102: {FieldID: 102, MemorySize: size2},
	})
	loadInfo.NumOfRows = 65

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:           true,
		textIndexExpansionFactor:        1.0,
		deltaDataExpansionFactor:        2.0,
		TieredEvictableMemoryCacheRatio: 1.0,
		TieredEvictableDiskCacheRatio:   1.0,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	validityBitmapBytes := expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(uint64(size1+size2)+2*validityBitmapBytes, usage.MemorySize, "each text field must include its word-aligned validity bitmap in logical estimate")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_DiskCacheRatioApplied() {
	// Verify TieredEvictableDiskCacheRatio is applied to mmap text index size.
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(100 * 1024 * 1024)
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	const diskCacheRatio = 0.3
	factor := resourceEstimateFactor{
		TieredEvictionEnabled:           true,
		textIndexExpansionFactor:        1.0,
		deltaDataExpansionFactor:        2.0,
		TieredEvictableMemoryCacheRatio: 1.0,
		TieredEvictableDiskCacheRatio:   diskCacheRatio,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows()), usage.MemorySize, "mmap text index validity bitmap must remain in memory")
	expected := uint64(float64(textIndexSize) * diskCacheRatio)
	suite.EqualValues(expected, usage.DiskSize, "disk cache ratio must be applied to mmap text index")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_ExpansionFactor() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(40 * 1024 * 1024)
	const expansionFactor = 2.0
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:           true,
		textIndexExpansionFactor:        expansionFactor,
		deltaDataExpansionFactor:        2.0,
		TieredEvictableMemoryCacheRatio: 1.0,
		TieredEvictableDiskCacheRatio:   1.0,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	expected := uint64(float64(textIndexSize)*expansionFactor) + expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(expected, usage.MemorySize)
}

func TestCheckLogicalSegmentSizeUsesJSONKeyStatsExpansionFactor(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.QueryNodeCfg.TieredEvictionEnabled.Key, "true")
	defer params.Reset(params.QueryNodeCfg.TieredEvictionEnabled.Key)
	params.Save(params.QueryNodeCfg.TieredEvictableMemoryCacheRatio.Key, "1.0")
	defer params.Reset(params.QueryNodeCfg.TieredEvictableMemoryCacheRatio.Key)
	params.Save(params.QueryNodeCfg.MmapJSONStats.Key, "false")
	defer params.Reset(params.QueryNodeCfg.MmapJSONStats.Key)
	params.Save(params.QueryNodeCfg.JSONKeyStatsExpansionFactor.Key, "3.0")
	defer params.Reset(params.QueryNodeCfg.JSONKeyStatsExpansionFactor.Key)

	const collectionID = int64(10)
	collectionManager := NewMockCollectionManager(t)
	segmentManager := NewMockSegmentManager(t)
	loader := &segmentLoader{
		manager: &Manager{
			Collection: collectionManager,
			Segment:    segmentManager,
		},
	}
	collectionManager.EXPECT().
		Get(collectionID).
		Return(NewCollectionWithoutSegcoreForTest(collectionID, &schemapb.CollectionSchema{
			Name: "test_json_stats_estimate",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		}))
	segmentManager.EXPECT().GetLogicalResource().Return(ResourceUsage{}).Twice()

	memoryBytes, diskBytes, err := loader.checkLogicalSegmentSize(context.Background(), []*querypb.SegmentLoadInfo{
		{
			CollectionID: collectionID,
			SegmentID:    20,
			NumOfRows:    1,
			JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
				101: {FieldID: 101, MemorySize: 100},
			},
		},
	}, 1024)

	assert.NoError(t, err)
	assert.EqualValues(t, 300, memoryBytes)
	assert.Zero(t, diskBytes)
}

func TestSeparateLoadInfoV2_ExternalFieldIndexNotSkipped(t *testing.T) {
	// Verifies that indexes on external fields are NOT skipped in separateLoadInfoV2.
	// Previously, external field indexes were filtered out, preventing index loading for external tables.
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "__virtual_pk__", FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{Name: "id", FieldID: 101, DataType: schemapb.DataType_Int64, ExternalField: "id"},
			{Name: "embedding", FieldID: 102, DataType: schemapb.DataType_FloatVector, ExternalField: "embedding"},
		},
	}

	loadInfo := &querypb.SegmentLoadInfo{
		StorageVersion: storage.StorageV3,
		IndexInfos: []*querypb.FieldIndexInfo{
			{
				FieldID:        101,
				IndexID:        1001,
				IndexFilePaths: []string{"index/101/file1", "index/101/file2"},
			},
			{
				FieldID:        102,
				IndexID:        1002,
				IndexFilePaths: []string{"index/102/file1"},
			},
		},
		// External segments have no BinlogPaths — data is loaded from manifest
		BinlogPaths: []*datapb.FieldBinlog{},
	}

	indexedFieldInfos, fieldBinlogs, _, _, _, _, _ := separateLoadInfoV2(loadInfo, schema)

	// External field indexes should be included (not skipped)
	assert.Len(t, indexedFieldInfos, 0, "no binlog paths means no indexed field infos via binlog matching")
	assert.Len(t, fieldBinlogs, 0, "no binlog paths for external segments")

	// The key point: fieldID2IndexInfo should contain external field indexes.
	// Even though indexedFieldInfos is empty (no binlog to match), the indexes are
	// still available in loadInfo.IndexInfos for the C++ managed loading path.
	// This test ensures the code doesn't filter them out from IndexInfos.
	assert.Len(t, loadInfo.IndexInfos, 2, "IndexInfos should still contain all external field indexes")
}

func TestSeparateLoadInfoV2_MixedExternalAndNormalFields(t *testing.T) {
	// Verify that normal field indexes are matched while external field binlogs are skipped.
	// Index info for both external and normal fields should remain in IndexInfos.
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "__virtual_pk__", FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{Name: "id", FieldID: 101, DataType: schemapb.DataType_Int64, ExternalField: "id"},
			{Name: "normal_field", FieldID: 103, DataType: schemapb.DataType_Int64},
		},
	}

	loadInfo := &querypb.SegmentLoadInfo{
		StorageVersion: storage.StorageV3,
		IndexInfos: []*querypb.FieldIndexInfo{
			{
				FieldID:        101,
				IndexID:        1001,
				IndexFilePaths: []string{"index/101/file1"},
			},
			{
				FieldID:        103,
				IndexID:        1003,
				IndexFilePaths: []string{"index/103/file1"},
			},
		},
		BinlogPaths: []*datapb.FieldBinlog{
			// Normal field has binlog; external field 101 does not
			{FieldID: 103, Binlogs: []*datapb.Binlog{{LogPath: "binlog/103"}}},
		},
	}

	indexedFieldInfos, fieldBinlogs, _, _, _, _, _ := separateLoadInfoV2(loadInfo, schema)

	// Normal field 103 has binlog + index → indexed
	assert.Len(t, indexedFieldInfos, 1)
	assert.Contains(t, indexedFieldInfos, int64(1003))
	assert.Len(t, fieldBinlogs, 0)
	// IndexInfos still contains both external and normal field indexes
	assert.Len(t, loadInfo.IndexInfos, 2)
}

// ExternalSegmentEstimateSuite tests resource estimation for external table segments
// with fake binlogs (pre-computed MemorySize from DataNode Take sampling).
type ExternalSegmentEstimateSuite struct {
	suite.Suite
	schema *schemapb.CollectionSchema
}

func (suite *ExternalSegmentEstimateSuite) SetupSuite() {
	paramtable.Init()
	suite.schema = &schemapb.CollectionSchema{
		Name:           "test_external_estimate",
		ExternalSource: "s3://bucket/data/",
		ExternalSpec:   `{"format":"parquet"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "__virtual_pk__", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col"},
			{
				FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec_col",
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
		},
	}
}

func (suite *ExternalSegmentEstimateSuite) externalLoadInfo(numRows int64, memorySize int64) *querypb.SegmentLoadInfo {
	return &querypb.SegmentLoadInfo{
		SegmentID:      1,
		CollectionID:   100,
		NumOfRows:      numRows,
		StorageVersion: storage.StorageV3,
		ManifestPath:   `{"ver":1,"base_path":"external/100/segments/1"}`,
		BinlogPaths: []*datapb.FieldBinlog{
			{
				FieldID:     0, // DefaultShortColumnGroupID
				ChildFields: []int64{100, 101, 102},
				Binlogs: []*datapb.Binlog{
					{LogID: 1, EntriesNum: numRows, MemorySize: memorySize, LogSize: memorySize},
				},
			},
		},
	}
}

func (suite *ExternalSegmentEstimateSuite) TestEstimatedBytesPerRow() {
	loadInfo := suite.externalLoadInfo(1000, 576000) // 576 bytes/row
	factor := resourceEstimateFactor{externalRawDataFactor: 1.0}

	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.NotNil(usage)
	suite.Equal(int64(576), loadInfo.EstimatedBytesPerRow)
}

func (suite *ExternalSegmentEstimateSuite) TestExternalRawDataFactor() {
	loadInfo := suite.externalLoadInfo(1000, 100000)
	factor := resourceEstimateFactor{externalRawDataFactor: 1.5}

	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	// PART 2 adds binlogSize (100000) to memory
	// PART 2.5 adds extra = 100000 * (1.5 - 1.0) = 50000
	suite.True(usage.MemorySize >= 150000, "should include raw data factor: got %d", usage.MemorySize)
}

func (suite *ExternalSegmentEstimateSuite) TestExternalRawDataFactorSkippedWithTieredEviction() {
	loadInfo := suite.externalLoadInfo(1000, 100000)
	factor := resourceEstimateFactor{
		externalRawDataFactor: 2.0,
		TieredEvictionEnabled: true,
	}

	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.Equal(int64(100), loadInfo.EstimatedBytesPerRow)

	baselineLoadInfo := suite.externalLoadInfo(1000, 100000)
	baselineFactor := resourceEstimateFactor{
		externalRawDataFactor: 1.0,
		TieredEvictionEnabled: true,
	}
	baselineUsage, err := estimateLoadingResourceUsageOfSegment(suite.schema, baselineLoadInfo, baselineFactor)
	suite.NoError(err)
	suite.Equal(baselineUsage.MemorySize, usage.MemorySize)
	suite.Equal(baselineUsage.DiskSize, usage.DiskSize)
}

func (suite *ExternalSegmentEstimateSuite) TestExternalRawDataFactor_NoExtraWhenFactorLe1() {
	loadInfo := suite.externalLoadInfo(1000, 100000)
	factor := resourceEstimateFactor{externalRawDataFactor: 0.8}

	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	// factor <= 1.0, no extra memory added by PART 2.5
	suite.True(usage.MemorySize >= 100000, "should include base binlog size")
}

func (suite *ExternalSegmentEstimateSuite) TestLazyLoadSubtractsRawData() {
	// Build a separate schema with warmup=disable on all external fields
	lazySchema := &schemapb.CollectionSchema{
		Name:           "test_external_lazy",
		ExternalSource: "s3://bucket/data/",
		ExternalSpec:   `{"format":"parquet"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "__virtual_pk__", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text_col",
				TypeParams: []*commonpb.KeyValuePair{{Key: common.WarmupKey, Value: common.WarmupDisable}},
			},
			{
				FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec_col",
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
					{Key: common.WarmupKey, Value: common.WarmupDisable},
				},
			},
		},
	}

	// Override global warmup defaults to disable
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.Key, common.WarmupDisable)
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredWarmupVectorField.Key, common.WarmupDisable)
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredWarmupScalarField.Key)
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredWarmupVectorField.Key)

	suite.True(isExternalCollectionLazyLoad(lazySchema), "schema should be detected as lazy load")

	loadInfo := suite.externalLoadInfo(1000, 100000)
	factor := resourceEstimateFactor{externalRawDataFactor: 1.0}

	// With lazy load, memory estimate should be less than or equal to
	// the non-lazy-load case (which is at least binlogSize=100000).
	// The exact value depends on PART 2's mmap/tiered logic.
	nonLazyUsage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)

	lazyUsage, err := estimateLoadingResourceUsageOfSegment(lazySchema, loadInfo, factor)
	suite.NoError(err)

	suite.True(lazyUsage.MemorySize <= nonLazyUsage.MemorySize,
		"lazy load memory (%d) should be <= non-lazy (%d)", lazyUsage.MemorySize, nonLazyUsage.MemorySize)
}

func TestGpuIndexRequiresGpu(t *testing.T) {
	tests := []struct {
		name     string
		params   []*commonpb.KeyValuePair
		expected bool
	}{
		{
			name: "GPU_CAGRA adapt for CPU",
			params: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "GPU_CAGRA"},
				{Key: "adapt_for_cpu", Value: "true"},
			},
			expected: false,
		},
		{
			name: "GPU_CUVS_CAGRA adapt for CPU",
			params: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "GPU_CUVS_CAGRA"},
				{Key: "adapt_for_cpu", Value: "1"},
			},
			expected: false,
		},
		{
			name: "GPU_CAGRA without adapt for CPU",
			params: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "GPU_CAGRA"},
			},
			expected: true,
		},
		{
			name: "GPU_CAGRA invalid adapt for CPU",
			params: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "GPU_CAGRA"},
				{Key: "adapt_for_cpu", Value: "invalid"},
			},
			expected: true,
		},
		{
			name: "other GPU index ignores adapt for CPU",
			params: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "GPU_IVF_FLAT"},
				{Key: "adapt_for_cpu", Value: "true"},
			},
			expected: true,
		},
		{
			name: "CPU index",
			params: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
			},
			expected: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.expected, gpuIndexRequiresGpu(test.params))
		})
	}

	t.Run("GPU_CAGRA adapt for CPU from load config", func(t *testing.T) {
		params := paramtable.Get()
		oldEnable := params.KnowhereConfig.Enable.GetValue()
		adaptKey := params.KnowhereConfig.IndexParam.KeyPrefix + "GPU_CAGRA.load.adapt_for_cpu"
		oldAdaptValue := params.GetWithDefault(adaptKey, "")
		defer params.Save(params.KnowhereConfig.Enable.Key, oldEnable)
		defer func() {
			if oldAdaptValue == "" {
				params.Remove(adaptKey)
				return
			}
			params.Save(adaptKey, oldAdaptValue)
		}()

		params.Save(params.KnowhereConfig.Enable.Key, "true")
		params.Save(adaptKey, "true")

		assert.False(t, gpuIndexRequiresGpu([]*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "GPU_CAGRA"},
		}))
	})
}

func TestEstimateLoadingResourceUsage_DroppedFieldSkipped(t *testing.T) {
	paramtable.Init()

	// Schema only has fieldID=100 and 101; fieldID=999 is "dropped" (not in schema)
	schema := &schemapb.CollectionSchema{
		Name: "test_dropped_field",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
		},
	}

	t.Run("index on dropped field is skipped", func(t *testing.T) {
		loadInfo := &querypb.SegmentLoadInfo{
			SegmentID:    1,
			CollectionID: 10,
			NumOfRows:    100,
			IndexInfos: []*querypb.FieldIndexInfo{
				{
					FieldID:        999, // dropped field
					IndexID:        2001,
					IndexFilePaths: []string{"index/999/file1"},
				},
			},
		}
		factor := resourceEstimateFactor{}
		usage, err := estimateLoadingResourceUsageOfSegment(schema, loadInfo, factor)
		assert.NoError(t, err)
		assert.NotNil(t, usage)
	})

	t.Run("binlog with dropped field in child fields is skipped", func(t *testing.T) {
		loadInfo := &querypb.SegmentLoadInfo{
			SegmentID:    2,
			CollectionID: 10,
			NumOfRows:    100,
			BinlogPaths: []*datapb.FieldBinlog{
				{
					FieldID: 888, // column group containing a dropped field
					Binlogs: []*datapb.Binlog{
						{LogSize: 1024},
					},
					ChildFields: []int64{999}, // dropped field
				},
			},
		}
		factor := resourceEstimateFactor{}
		usage, err := estimateLoadingResourceUsageOfSegment(schema, loadInfo, factor)
		assert.NoError(t, err)
		assert.NotNil(t, usage)
	})
}

func (suite *SegmentLoaderDetailSuite) TestEstimateSegmentLoadingResourceUsagePartialLoadUsesFullMetadata() {
	schema := suite.manager.Collection.Get(suite.collectionID).Schema()
	suite.Require().Greater(len(schema.GetFields()), 1)

	partialCollectionID := rand.Int63()
	loadFields := make([]int64, 0, len(schema.GetFields())-1)
	for _, field := range schema.GetFields()[:len(schema.GetFields())-1] {
		loadFields = append(loadFields, field.GetFieldID())
	}
	loadMeta := &querypb.LoadMetaInfo{
		LoadType:     querypb.LoadType_LoadCollection,
		CollectionID: partialCollectionID,
		PartitionIDs: []int64{suite.partitionID},
		LoadFields:   loadFields,
	}
	suite.Require().NoError(suite.manager.Collection.PutOrRef(
		partialCollectionID,
		schema,
		mock_segcore.GenTestIndexMeta(partialCollectionID, schema),
		loadMeta,
	))

	descriptorFieldID := schema.GetFields()[len(schema.GetFields())-1].GetFieldID()
	newLoadInfo := func(collectionID int64) *querypb.SegmentLoadInfo {
		return &querypb.SegmentLoadInfo{
			SegmentID:      rand.Int63(),
			CollectionID:   collectionID,
			NumOfRows:      10,
			StorageVersion: storage.StorageV3,
			ManifestPath:   "files/manifest",
			Statslogs: []*datapb.FieldBinlog{{
				FieldID: descriptorFieldID,
				Binlogs: []*datapb.Binlog{{MemorySize: 40}},
			}},
			Stats: &datapb.Statistics{
				InsertBinlogSize: 100,
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{{
						GroupId:    descriptorFieldID,
						FieldIds:   []int64{descriptorFieldID},
						MemorySize: 100,
					}},
				},
			},
		}
	}

	loader := suite.loader
	fullUsage, _, err := loader.estimateSegmentLoadingResourceUsage(context.Background(), newLoadInfo(suite.collectionID))
	suite.Require().NoError(err)
	partialUsage, _, err := loader.estimateSegmentLoadingResourceUsage(context.Background(), newLoadInfo(partialCollectionID))
	suite.Require().NoError(err)
	suite.Greater(fullUsage.MemorySize, uint64(0))
	suite.Equal(fullUsage, partialUsage)
}

func TestSegmentLoader(t *testing.T) {
	suite.Run(t, &SegmentLoaderSuite{})
	suite.Run(t, &SegmentLoaderDetailSuite{})
	suite.Run(t, &SegmentLoaderTextIndexEstimateSuite{})
	suite.Run(t, &ExternalSegmentEstimateSuite{})
}

func TestResolveSegmentEstimateLogs(t *testing.T) {
	newSchema := func() *schemapb.CollectionSchema {
		return &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "value", DataType: schemapb.DataType_VarChar},
			},
		}
	}
	schema := newSchema()
	newLoadInfo := func() *querypb.SegmentLoadInfo {
		return &querypb.SegmentLoadInfo{
			StorageVersion:   storage.StorageV3,
			ManifestPath:     "files/manifest",
			NumOfRows:        10,
			IndexInfos:       []*querypb.FieldIndexInfo{{FieldID: 101}},
			TextStatsLogs:    map[int64]*datapb.TextIndexStats{101: {MemorySize: 40}},
			JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{101: {MemorySize: 50}},
			Deltalogs: []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{MemorySize: 20}},
			}},
			Stats: &datapb.Statistics{
				InsertBinlogSize: 100,
				DeltaBinlogSize:  50,
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{{
						GroupId:    0,
						FieldIds:   []int64{100, 101},
						MemorySize: 100,
					}},
				},
			},
		}
	}
	loadInfo := newLoadInfo()

	binlogs, deltalogs := loadresource.ResolveSegmentEstimateLogs(schema, loadInfo)
	assert.Empty(t, loadInfo.GetBinlogPaths())
	assert.Len(t, binlogs, 1)
	assert.Equal(t, int64(0), binlogs[0].GetFieldID())
	assert.Equal(t, []int64{100, 101}, binlogs[0].GetChildFields())
	assert.Equal(t, int64(100), binlogs[0].GetBinlogs()[0].GetMemorySize())
	assert.Len(t, loadInfo.GetDeltalogs(), 1)
	assert.Len(t, deltalogs, 1)
	assert.Equal(t, int64(50), deltalogs[0].GetBinlogs()[0].GetMemorySize())
	assert.NotSame(t, loadInfo.GetDeltalogs()[0], deltalogs[0])
	assert.Len(t, loadInfo.GetIndexInfos(), 1)
	binlogs[0].ChildFields[0] = 999
	assert.Equal(t, []int64{100, 101}, loadInfo.GetStats().GetLoadResource().GetColumnGroups()[0].GetFieldIds())

	manual := newLoadInfo()
	manual.Stats.LoadResource = nil
	manual.BinlogPaths = []*datapb.FieldBinlog{{
		FieldID:     0,
		ChildFields: []int64{100, 101},
		Binlogs:     []*datapb.Binlog{{EntriesNum: 10, MemorySize: 100}},
	}}
	manual.Deltalogs = append(manual.Deltalogs, &datapb.FieldBinlog{Binlogs: []*datapb.Binlog{{MemorySize: 30}}})
	factor := resourceEstimateFactor{
		deltaDataExpansionFactor:        2,
		textIndexExpansionFactor:        1,
		TieredEvictableMemoryCacheRatio: 1,
		TieredEvictableDiskCacheRatio:   1,
	}
	adaptedUsage, err := estimateLoadingResourceUsageOfSegment(schema, newLoadInfo(), factor)
	assert.NoError(t, err)
	manualUsage, err := estimateLoadingResourceUsageOfSegment(schema, manual, factor)
	assert.NoError(t, err)
	assert.Equal(t, manualUsage, adaptedUsage)
	adaptedUsage, err = estimateLogicalResourceUsageOfSegment(schema, newLoadInfo(), factor)
	assert.NoError(t, err)
	manualUsage, err = estimateLogicalResourceUsageOfSegment(schema, manual, factor)
	assert.NoError(t, err)
	assert.Equal(t, manualUsage, adaptedUsage)

	loadInfo.GetStats().InsertBinlogSize = 99
	binlogs, _ = loadresource.ResolveSegmentEstimateLogs(schema, loadInfo)
	assert.Len(t, binlogs, 1)

	for name, mutate := range map[string]func(*querypb.SegmentLoadInfo, *schemapb.CollectionSchema){
		"existing binlogs": func(_ *querypb.SegmentLoadInfo, _ *schemapb.CollectionSchema) {},
		"nil stats": func(info *querypb.SegmentLoadInfo, _ *schemapb.CollectionSchema) {
			info.Stats = nil
		},
		"external": func(_ *querypb.SegmentLoadInfo, schema *schemapb.CollectionSchema) {
			schema.Fields[0].ExternalField = "external_id"
		},
		"non v3": func(info *querypb.SegmentLoadInfo, _ *schemapb.CollectionSchema) {
			info.StorageVersion = storage.StorageV2
		},
		"missing manifest": func(info *querypb.SegmentLoadInfo, _ *schemapb.CollectionSchema) {
			info.ManifestPath = ""
		},
	} {
		t.Run(name, func(t *testing.T) {
			info := newLoadInfo()
			info.BinlogPaths = []*datapb.FieldBinlog{{FieldID: 99}}
			testSchema := newSchema()
			mutate(info, testSchema)
			gotBinlogs, gotDeltalogs := loadresource.ResolveSegmentEstimateLogs(testSchema, info)
			assert.Equal(t, info.GetBinlogPaths(), gotBinlogs)
			assert.Equal(t, info.GetDeltalogs(), gotDeltalogs)
		})
	}

	t.Run("empty groups are valid for an empty segment", func(t *testing.T) {
		info := newLoadInfo()
		info.Stats.InsertBinlogSize = 0
		info.Stats.LoadResource.ColumnGroups = nil

		gotBinlogs, gotDeltalogs := loadresource.ResolveSegmentEstimateLogs(schema, info)
		assert.Empty(t, gotBinlogs)
		assert.Len(t, gotDeltalogs, 1)
		assert.EqualValues(t, 50, gotDeltalogs[0].GetBinlogs()[0].GetMemorySize())
	})
}

func TestDeltaSourceUnchangedOrderIndependent(t *testing.T) {
	logs := func(ids ...int64) []*datapb.Binlog {
		result := make([]*datapb.Binlog, 0, len(ids))
		for _, id := range ids {
			result = append(result, &datapb.Binlog{LogID: id})
		}
		return result
	}
	current := &querypb.SegmentLoadInfo{ManifestPath: "manifest", Deltalogs: []*datapb.FieldBinlog{
		{FieldID: 1, Binlogs: logs(1, 2)}, {FieldID: 2, Binlogs: logs(3)},
	}}
	incoming := proto.Clone(current).(*querypb.SegmentLoadInfo)
	incoming.Deltalogs = []*datapb.FieldBinlog{
		{FieldID: 2, Binlogs: logs(3, 3)}, {FieldID: 1, Binlogs: logs(2, 1)},
	}
	require.True(t, deltaSourceUnchanged(current, incoming))
	require.EqualValues(t, 1, current.Deltalogs[0].Binlogs[0].LogID, "comparison must not mutate input")
	incoming.Deltalogs[1].Binlogs[0].LogID = 4
	require.False(t, deltaSourceUnchanged(current, incoming))
	incoming = proto.Clone(current).(*querypb.SegmentLoadInfo)
	incoming.Deltalogs[0].Binlogs[0].LogPath = "another/path"
	require.False(t, deltaSourceUnchanged(current, incoming))
	incoming = proto.Clone(current).(*querypb.SegmentLoadInfo)
	incoming.Deltalogs[0].FieldID = 3
	require.False(t, deltaSourceUnchanged(current, incoming))
	require.True(t, deltaSourceUnchanged(nil, &querypb.SegmentLoadInfo{}))
}

func TestLocalSegmentReopenPreparationFailure(t *testing.T) {
	oldInfo := &querypb.SegmentLoadInfo{CollectionID: 1000, SegmentID: 3000, ManifestPath: "old"}
	segment := newReopenTestSegment(milvusTableCollectionSchema(false), oldInfo)
	injected := merr.WrapErrParameterInvalidMsg("invalid index load parameters")
	patch := mockey.Mock(prepareIndexLoadParams).Return(injected).Build()
	defer patch.UnPatch()
	err := segment.reopen(context.Background(), &querypb.SegmentLoadInfo{ManifestPath: "new"}, func() error {
		t.Fatal("delete replay must not run when index preparation fails")
		return nil
	})
	require.ErrorIs(t, err, injected)
	require.Same(t, oldInfo, segment.LoadInfo())
}

func TestReopenSegmentsResourceAndMissingSegment(t *testing.T) {
	paramtable.Init()
	for _, failResource := range []bool{true, false} {
		name := "missing_segment"
		if failResource {
			name = "resource_failure"
		}
		t.Run(name, func(t *testing.T) {
			loader := &segmentLoader{manager: NewManager(), loadingSegments: typeutil.NewConcurrentMap[int64, *loadResult]()}
			var resourceErr error
			if failResource {
				resourceErr = merr.Wrap(merr.ErrServiceNotReady, "resource reservation unavailable")
			}
			request := mockey.Mock((*segmentLoader).requestResource).Return(requestResourceResult{}, resourceErr).Build()
			defer request.UnPatch()
			freed := 0
			free := mockey.Mock((*segmentLoader).freeRequestResource).To(func(_ *segmentLoader, _ requestResourceResult) {
				freed++
			}).Build()
			defer free.UnPatch()
			err := loader.ReopenSegments(context.Background(), []*querypb.SegmentLoadInfo{{CollectionID: 1000, SegmentID: 3000}})
			if failResource {
				require.ErrorIs(t, err, resourceErr)
				require.Zero(t, freed)
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, freed)
			}
		})
	}
}

func TestWithoutJSONFlatIndexes(t *testing.T) {
	input := &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{
		{IndexID: 1, FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "JSON"}}, IndexSize: 1 << 40},
		{IndexID: 2, FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "VARCHAR"}}},
		{IndexID: 3, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}}},
		{IndexID: 4, FieldID: 102, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "JSON"}}},
	}}
	prepared := withoutJSONFlatIndexes(input, &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_JSON}, {FieldID: 102, DataType: schemapb.DataType_Int64}}})
	require.Len(t, prepared.GetIndexInfos(), 3)
	assert.EqualValues(t, 2, prepared.GetIndexInfos()[0].GetIndexID())
	assert.EqualValues(t, 4, prepared.GetIndexInfos()[2].GetIndexID())
	assert.Len(t, input.GetIndexInfos(), 4)
}

func TestLoadingResourceJSONFlatReservation(t *testing.T) {
	for _, scenario := range []struct {
		name      string
		gpuLimit  bool
		noIndexes bool
	}{
		{name: "success"},
		{name: "gpu limit", gpuLimit: true},
		{name: "no indexes", noIndexes: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			paramtable.Init()
			params := paramtable.Get()
			key, previous := params.QueryNodeCfg.TieredEvictionEnabled.Key, params.QueryNodeCfg.TieredEvictionEnabled.GetValue()
			require.NoError(t, params.Save(key, "false"))
			t.Cleanup(func() { require.NoError(t, params.Save(key, previous)) })

			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_JSON}}}
			collections := NewMockCollectionManager(t)
			if !scenario.noIndexes {
				collections.EXPECT().Get(int64(100)).Return(NewCollectionWithoutSegcoreForTest(100, schema)).Once()
			}
			loader := &segmentLoader{
				manager:                   &Manager{Collection: collections},
				duf:                       &diskUsageFetcher{usage: atomic.NewInt64(0), err: atomic.NewError(nil)},
				committedResourceNotifier: syncutil.NewVersionedNotifier(),
			}
			input := &querypb.SegmentLoadInfo{CollectionID: 100, SegmentID: 1}
			if !scenario.noIndexes {
				input.IndexInfos = []*querypb.FieldIndexInfo{
					{IndexID: 10, FieldID: 101, IndexSize: 1 << 40, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "JSON"}}},
					{IndexID: 11, FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "DOUBLE"}}},
				}
			}
			original := proto.Clone(input).(*querypb.SegmentLoadInfo)
			resource := LoadResource{MemorySize: 10, DiskSize: 2}
			estimated := 0
			for _, patch := range []*mockey.Mocker{
				mockey.Mock(hardware.GetUsedMemoryCount).Return(uint64(100)).Build(),
				mockey.Mock(hardware.GetMemoryCount).Return(uint64(1000)).Build(),
				mockey.Mock(hardware.GetAllGPUMemoryInfo).Return([]hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 100}}, nil).Build(),
				mockey.Mock((*segmentLoader).estimateSegmentLoadingResourceUsage).To(
					func(_ *segmentLoader, _ context.Context, infos ...*querypb.SegmentLoadInfo) (*ResourceUsage, uint64, error) {
						estimated++
						require.Len(t, infos, 1)
						if scenario.noIndexes {
							require.Same(t, input, infos[0])
						} else {
							require.Len(t, infos[0].GetIndexInfos(), 1)
							require.EqualValues(t, 11, infos[0].GetIndexInfos()[0].GetIndexID())
						}
						usage := &ResourceUsage{MemorySize: resource.MemorySize, DiskSize: resource.DiskSize}
						if scenario.gpuLimit {
							usage.FieldGpuMemorySize = []uint64{1000}
						}
						return usage, usage.MemorySize, nil
					}).Build(),
			} {
				t.Cleanup(func() { patch.UnPatch() })
			}
			result, err := loader.requestResource(context.Background(), input)
			require.Equal(t, 1, estimated)
			require.True(t, proto.Equal(original, input), "shared load metadata must remain unchanged")
			if scenario.gpuLimit {
				require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
				require.Zero(t, result.Resource)
			} else {
				require.NoError(t, err)
				require.Equal(t, resource, result.Resource)
				require.Equal(t, resource, loader.committedResource)
				loader.freeRequestResource(result)
			}
			require.Zero(t, loader.committedResource)
		})
	}
}

// No manager, background disk fetcher, or object store is needed for admission.
func newResourceTestLoader(t *testing.T, tiered bool, usage *ResourceUsage) *segmentLoader {
	t.Helper()
	paramtable.InitWithBaseTable(paramtable.NewBaseTable(
		paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files([]string{})))
	params := paramtable.Get()
	for key, value := range map[string]string{
		params.QueryNodeCfg.TieredEvictionEnabled.Key:               strconv.FormatBool(tiered),
		params.QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key: "90",
		params.QueryNodeCfg.DiskCapacityLimit.Key:                   "1",
	} {
		original, err := paramtable.GetBaseTable().Load(key)
		require.NoError(t, params.Save(key, value))
		t.Cleanup(func() {
			if err != nil {
				require.NoError(t, params.Reset(key))
			} else {
				require.NoError(t, params.Save(key, original))
			}
		})
	}
	for _, patch := range []*mockey.Mocker{
		mockey.Mock(hardware.GetUsedMemoryCount).Return(uint64(100)).Build(),
		mockey.Mock(hardware.GetMemoryCount).Return(uint64(1000)).Build(),
		mockey.Mock(hardware.GetAllGPUMemoryInfo).Return([]hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 100}}, nil).Build(),
		mockey.Mock((*segmentLoader).estimateSegmentLoadingResourceUsage).To(
			func(_ *segmentLoader, _ context.Context, _ ...*querypb.SegmentLoadInfo) (*ResourceUsage, uint64, error) {
				return usage, usage.MemorySize, nil
			}).Build(),
	} {
		t.Cleanup(func() { patch.UnPatch() })
	}
	return &segmentLoader{
		duf:                       &diskUsageFetcher{usage: atomic.NewInt64(0), err: atomic.NewError(nil)},
		committedResourceNotifier: syncutil.NewVersionedNotifier(),
	}
}

func TestLoadingResourceReturnUnlocksAccounting(t *testing.T) {
	loader := newResourceTestLoader(t, true, &ResourceUsage{MemorySize: 10})
	previous := LoadResource{MemorySize: 20}
	loader.committedResource = previous
	entered := make(chan LoadResource, 1)
	resume := make(chan struct{})
	releasePatch := mockey.Mock(releaseLoadingResource).To(func(resource LoadResource) {
		entered <- resource
		<-resume
	}).Build()
	defer releasePatch.UnPatch()
	var workers sync.WaitGroup
	defer workers.Wait()
	defer close(resume)
	workers.Add(1)
	go func() {
		defer workers.Done()
		loader.freeRequestResource(requestResourceResult{Resource: previous})
	}()
	require.Equal(t, previous, <-entered)
	workers.Add(1)
	done := make(chan LoadResource, 1)
	go func() {
		defer workers.Done()
		loader.mut.Lock()
		committed := loader.committedResource
		loader.mut.Unlock()
		done <- committed
	}()
	select {
	case committed := <-done:
		require.Zero(t, committed)
	case <-time.After(2 * time.Second):
		t.Fatal("native release held the Go accounting lock")
	}
}

func TestLoadingResourceValidationDoesNotCommit(t *testing.T) {
	for _, reason := range []string{"memory_limit", "disk_limit", "gpu_limit"} {
		t.Run(reason, func(t *testing.T) {
			usage := &ResourceUsage{MemorySize: 10, DiskSize: 2}
			loader := newResourceTestLoader(t, false, usage)
			initial := LoadResource{MemorySize: 20, DiskSize: 4}
			switch reason {
			case "memory_limit":
				initial.MemorySize = 1000
			case "disk_limit":
				initial.DiskSize = paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64()
			case "gpu_limit":
				usage.FieldGpuMemorySize = []uint64{100}
			}
			loader.committedResource = initial
			result, err := loader.requestResource(context.Background(), &querypb.SegmentLoadInfo{SegmentID: 1})
			require.Error(t, err)
			require.Zero(t, result.Resource)
			require.Equal(t, initial, loader.committedResource)
			switch reason {
			case "memory_limit":
				require.ErrorIs(t, err, merr.ErrServiceMemoryLimitExceeded)
			case "disk_limit":
				require.ErrorIs(t, err, merr.ErrServiceDiskLimitExceeded)
			default:
				require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
			}
		})
	}
}

func TestLoadingResourceTieredReservationRollback(t *testing.T) {
	for _, reason := range []string{"memory_limit", "disk_limit", "gpu_limit", "disk_usage_error"} {
		t.Run(reason, func(t *testing.T) {
			usage := &ResourceUsage{MemorySize: 10, DiskSize: 2}
			loader := newResourceTestLoader(t, true, usage)
			initial := LoadResource{MemorySize: 20, DiskSize: 4}
			diskErr := merr.WrapErrServiceInternalMsg("disk usage unavailable")
			switch reason {
			case "memory_limit":
				initial.MemorySize = 1000
			case "disk_limit":
				initial.DiskSize = paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64()
			case "gpu_limit":
				usage.FieldGpuMemorySize = []uint64{100}
			case "disk_usage_error":
				loader.duf.err.Store(diskErr)
			}
			loader.committedResource = initial

			reserveCalls := 0
			reservePatch := mockey.Mock(tryReserveLoadingResource).To(func(resource LoadResource) bool {
				reserveCalls++
				require.Equal(t, LoadResource{MemorySize: 10, DiskSize: 2}, resource)
				return true
			}).Build()
			defer reservePatch.UnPatch()
			var released []LoadResource
			unlocked := false
			releasePatch := mockey.Mock(releaseLoadingResource).To(func(resource LoadResource) {
				released = append(released, resource)
				unlocked = loader.mut.TryLock()
				if unlocked {
					loader.mut.Unlock()
				}
			}).Build()
			defer releasePatch.UnPatch()

			result, err := loader.requestResource(context.Background(), &querypb.SegmentLoadInfo{SegmentID: 1})
			require.Error(t, err)
			require.Zero(t, result.Resource)
			require.Equal(t, initial, loader.committedResource)
			require.Equal(t, 1, reserveCalls)
			require.Equal(t, []LoadResource{{MemorySize: 10, DiskSize: 2}}, released)
			require.True(t, unlocked)
			switch reason {
			case "memory_limit":
				require.ErrorIs(t, err, merr.ErrServiceMemoryLimitExceeded)
			case "disk_limit":
				require.ErrorIs(t, err, merr.ErrServiceDiskLimitExceeded)
			case "gpu_limit":
				require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
			case "disk_usage_error":
				require.ErrorIs(t, err, diskErr)
			}
		})
	}
}

func TestLoadingResourceTieredReservationFailure(t *testing.T) {
	loader := newResourceTestLoader(t, true, &ResourceUsage{MemorySize: 10, DiskSize: 2})
	initial := LoadResource{MemorySize: 20, DiskSize: 4}
	loader.committedResource = initial
	reservePatch := mockey.Mock(tryReserveLoadingResource).Return(false).Build()
	defer reservePatch.UnPatch()
	releaseCalls := 0
	releasePatch := mockey.Mock(releaseLoadingResource).To(func(LoadResource) { releaseCalls++ }).Build()
	defer releasePatch.UnPatch()

	result, err := loader.requestResource(context.Background(), &querypb.SegmentLoadInfo{SegmentID: 1})
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.Zero(t, result.Resource)
	require.Equal(t, initial, loader.committedResource)
	require.Zero(t, releaseCalls)
}

func TestLoadingResourceConcurrentCommit(t *testing.T) {
	loader := newResourceTestLoader(t, false, &ResourceUsage{MemorySize: 400})
	var workers sync.WaitGroup
	start := make(chan struct{})
	results := make(chan requestResourceResult, 8)
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			result, err := loader.requestResource(context.Background(), &querypb.SegmentLoadInfo{SegmentID: 1})
			if err != nil {
				errs <- err
				return
			}
			results <- result
		}()
	}
	close(start)
	workers.Wait()
	close(results)
	close(errs)
	require.Len(t, results, 2)
	require.Len(t, errs, 6)
	require.Equal(t, uint64(800), loader.committedResource.MemorySize)
	for err := range errs {
		require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	}
	for result := range results {
		loader.freeRequestResource(result)
	}
	require.Zero(t, loader.committedResource)
}
