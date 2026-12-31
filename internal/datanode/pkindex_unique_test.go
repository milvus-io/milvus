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

package datanode

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/datanode/importv3"
	pkunique "github.com/milvus-io/milvus/internal/datanode/pkindex/unique"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/objstore"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func newPKUniqueTestNode(t *testing.T, factory StorageFactory) *DataNode {
	t.Helper()
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.LocalStorageCfg.Path.Key, t.TempDir())
	t.Cleanup(func() { pt.Reset(pt.LocalStorageCfg.Path.Key) })

	node := NewDataNode(context.Background())
	node.importScheduler = importv2.NewScheduler(importv2.NewTaskManager())
	node.importV3Scheduler = importv3.NewScheduler(node.ctx, nodeTaskCapacity, importv3.NewMetrics(node.GetNodeID()))
	t.Cleanup(node.importV3Scheduler.Close)
	if factory != nil {
		node.storageFactory = factory
	}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	require.NoError(t, node.initPKUniqueExecutor())
	require.NotNil(t, node.pkUniqueExecutor)
	node.pkUniqueExecutor.Start()
	t.Cleanup(func() {
		node.closePKUniqueExecutor()
		node.cancel()
	})
	return node
}

func pkUniqueProps(taskType taskcommon.Type, taskID, runID, slot int64) map[string]string {
	p := taskcommon.NewProperties(nil)
	p.AppendClusterID("by-dev")
	p.AppendTaskID(taskID)
	p.AppendType(taskType)
	p.AppendTaskVersion(runID)
	p.AppendTaskSlot(slot)
	p.AppendTaskResource(taskcommon.Resource{CPU: 2, Memory: 64 << 20})
	return p
}

func writeDNCoarseSST(t *testing.T, store pkindex.Store, basePath string, id int64, pks []int64, partID int64) *pkindexpb.SSTRef {
	t.Helper()
	dir := t.TempDir()
	w, err := sst.NewWriter(dir, sst.ID(id), sst.WithAnchorCollector(sst.AnchorConfig{
		Enabled:     true,
		Truncator:   sst.DefaultBackfillTruncator,
		SampleBytes: 64,
		MaxBytes:    64 << 10,
	}))
	require.NoError(t, err)
	val := codec.EncodePKEntry(codec.PKEntry{PartitionID: partID})
	for _, pk := range pks {
		require.NoError(t, w.Add(codec.EncodeInt64PK(pk), val))
	}
	info, err := w.Close()
	require.NoError(t, err)
	require.NoError(t, store.UploadFile(context.Background(), pkindex.SSTKey(basePath, id), filepath.Join(dir, sst.FileName(sst.ID(id)))))
	return &pkindexpb.SSTRef{
		Id:          int64(info.ID),
		TableFormat: uint32(info.TableFormat),
		Size:        info.Size,
		MinKey:      info.MinKey,
		MaxKey:      info.MaxKey,
		NumEntries:  info.NumEntries,
		SortedRunId: 0,
	}
}

func TestPKUniqueHummerEmptyPayloadAndMalformedRequests(t *testing.T) {
	node := newPKUniqueTestNode(t, nil)
	ctx := context.Background()

	// CRITICAL Hummer invariant #1: empty Payload after Hummer reloadFromKV MUST be
	// rejected with ErrServiceInternal (SystemError, NOT ErrParameterInvalid) so
	// Hummer marks JobStateRetry instead of accepting a zero-value proto.
	for _, taskType := range []taskcommon.Type{taskcommon.PKScanSort, taskcommon.PKPlanSplit, taskcommon.PKRangeMerge} {
		t.Run("empty_payload_"+taskType, func(t *testing.T) {
			for _, payload := range [][]byte{nil, {}} {
				status, err := node.CreateTask(ctx, &workerpb.CreateTaskRequest{
					Properties: pkUniqueProps(taskType, 1, 1, 8),
					Payload:    payload,
				})
				require.NoError(t, err)
				require.False(t, merr.Ok(status))
				require.ErrorIs(t, merr.Error(status), merr.ErrServiceInternal)
				require.NotErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
			}
		})

		t.Run("corrupt_payload_"+taskType, func(t *testing.T) {
			status, err := node.CreateTask(ctx, &workerpb.CreateTaskRequest{
				Properties: pkUniqueProps(taskType, 2, 1, 8),
				Payload:    []byte{0xff, 0xfe},
			})
			require.NoError(t, err)
			require.ErrorIs(t, merr.Error(status), merr.ErrServiceInternal)
		})
	}

	// Missing TaskId/CollectionId/inputs in decoded proto must also return ErrServiceInternal.
	badScan, err := proto.Marshal(&pkindexpb.PKScanSortRequest{TaskId: 10})
	require.NoError(t, err)
	status, err := node.CreateTask(ctx, &workerpb.CreateTaskRequest{
		Properties: pkUniqueProps(taskcommon.PKScanSort, 10, 1, 8),
		Payload:    badScan,
	})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(status), merr.ErrServiceInternal)

	// Task ID mismatch between properties and payload -> ErrServiceInternal.
	mismatchPlan, err := proto.Marshal(&pkindexpb.PKPlanSplitRequest{
		TaskId: 99, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 1, Vchannel: "v0", StagingSstBasePath: "b", TargetReducers: 2,
		StorageConfig: &indexpb.StorageConfig{StorageType: "local"},
	})
	require.NoError(t, err)
	status, err = node.CreateTask(ctx, &workerpb.CreateTaskRequest{
		Properties: pkUniqueProps(taskcommon.PKPlanSplit, 88, 1, 1),
		Payload:    mismatchPlan,
	})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(status), merr.ErrServiceInternal)
}

func TestPKUniqueHummerOuterStatusSuccessOnFailed704(t *testing.T) {
	// CRITICAL Hummer invariant #2: On a Failed(704) duplicate-PK task,
	// outer QueryTaskResponse.Status MUST ALWAYS be merr.Success(), while inner
	// result.Status carries ErrDuplicatePrimaryKey (code 704, InputError, Retriable=false).
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	baseStore := objstore.New(cm)
	stagingBase := filepath.Join(root, "staging")
	sstBase := filepath.Join(root, "sst")

	ref1 := writeDNCoarseSST(t, baseStore, stagingBase, 1, []int64{1, 5, 10}, 10)
	ref2 := writeDNCoarseSST(t, baseStore, stagingBase, 2, []int64{2, 5, 20}, 10) // duplicate PK 5

	factory := pkindexStorageFactoryFunc(func(context.Context, *indexpb.StorageConfig) (storage.ChunkManager, error) {
		return cm, nil
	})
	node := newPKUniqueTestNode(t, factory)
	ctx := context.Background()

	req := &pkindexpb.PKRangeMergeRequest{
		TaskId:             42,
		RunId:              1,
		JobId:              7,
		Mode:               pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId:       100,
		IndexId:            7,
		Vchannel:           "v0",
		StagingSstBasePath: stagingBase,
		CoarseSsts:         []*pkindexpb.SSTRef{ref1, ref2},
		SstBasePath:        sstBase,
		SortedRunId:        1,
		OutputIdBegin:      100,
		OutputIdEnd:        110,
		TargetFileSize:     1 << 20,
		StorageConfig:      &indexpb.StorageConfig{StorageType: "local", RootPath: root},
	}
	payload, err := proto.Marshal(req)
	require.NoError(t, err)
	status, err := node.CreateTask(ctx, &workerpb.CreateTaskRequest{
		Properties: pkUniqueProps(taskcommon.PKRangeMerge, 42, 1, 8),
		Payload:    payload,
	})
	require.NoError(t, err)
	require.True(t, merr.Ok(status), "%v", status)

	var resp *workerpb.QueryTaskResponse
	require.Eventually(t, func() bool {
		var qErr error
		resp, qErr = node.QueryTask(ctx, &workerpb.QueryTaskRequest{
			Properties: pkUniqueProps(taskcommon.PKRangeMerge, 42, 1, 8),
		})
		if qErr != nil || !merr.Ok(resp.GetStatus()) {
			return false
		}
		st, stErr := taskcommon.NewProperties(resp.GetProperties()).GetTaskState()
		return stErr == nil && st == taskcommon.Failed
	}, 10*time.Second, 10*time.Millisecond)

	// Outer QueryTaskResponse.Status MUST be Success (code 0)!
	require.True(t, merr.Ok(resp.GetStatus()), "outer QueryTaskResponse.Status MUST be Success on Failed(704), got %v", resp.GetStatus())
	resProps := taskcommon.NewProperties(resp.GetProperties())
	st, err := resProps.GetTaskState()
	require.NoError(t, err)
	require.Equal(t, taskcommon.Failed, st)
	require.Contains(t, resProps.GetTaskReason(), "duplicate primary key")

	inner := &pkindexpb.PKRangeMergeResult{}
	require.NoError(t, proto.Unmarshal(resp.GetPayload(), inner))
	require.Equal(t, int32(704), inner.GetStatus().GetCode())
	require.Equal(t, "true", inner.GetStatus().GetExtraInfo()["is_input_error"])
	require.False(t, inner.GetStatus().GetRetriable())
	require.False(t, inner.GetRetriable())
	require.ErrorIs(t, merr.Error(inner.GetStatus()), merr.ErrDuplicatePrimaryKey)

	// Unknown task returns State=None with outer Status=Success.
	unknownResp, err := node.QueryTask(ctx, &workerpb.QueryTaskRequest{
		Properties: pkUniqueProps(taskcommon.PKRangeMerge, 9999, 1, 8),
	})
	require.NoError(t, err)
	require.True(t, merr.Ok(unknownResp.GetStatus()))
	unknownState, err := taskcommon.NewProperties(unknownResp.GetProperties()).GetTaskState()
	require.NoError(t, err)
	require.Equal(t, taskcommon.None, unknownState)

	// DropTask succeeds and removes the task.
	dropStatus, err := node.DropTask(ctx, &workerpb.DropTaskRequest{
		Properties: pkUniqueProps(taskcommon.PKRangeMerge, 42, 1, 8),
	})
	require.NoError(t, err)
	require.True(t, merr.Ok(dropStatus))
	afterDrop, err := node.QueryTask(ctx, &workerpb.QueryTaskRequest{
		Properties: pkUniqueProps(taskcommon.PKRangeMerge, 42, 1, 8),
	})
	require.NoError(t, err)
	afterState, err := taskcommon.NewProperties(afterDrop.GetProperties()).GetTaskState()
	require.NoError(t, err)
	require.Equal(t, taskcommon.None, afterState)

	// Also verify PKScanSort Failed(704) keeps outer QueryTaskResponse.Status == Success.
	scanSchema := &schemapb.CollectionSchema{
		Name: "dup_scan_test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
	storageCfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	w, err := storage.NewBinlogRecordWriter(
		ctx, 100, 10, 555, scanSchema, allocator.NewLocalAllocator(1, 1<<20), 1<<20, 2,
		storage.WithVersion(storage.StorageV3), storage.WithStorageConfig(storageCfg),
	)
	require.NoError(t, err)
	arrowSchema, err := storage.ConvertToArrowSchema(scanSchema, true)
	require.NoError(t, err)
	rb := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	rb.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
	rb.Field(1).(*array.Int64Builder).AppendValues([]int64{100, 101}, nil)
	rb.Field(2).(*array.Int64Builder).AppendValues([]int64{888, 888}, nil) // duplicate PK 888
	rec := storage.NewSimpleArrowRecord(rb.NewRecord(), map[storage.FieldID]int{0: 0, 1: 1, 100: 2})
	rb.Release()
	require.NoError(t, w.Write(rec))
	rec.Release()
	require.NoError(t, w.Close())
	_, _, _, dupManifest, _ := w.GetLogs()

	scanReq := &pkindexpb.PKScanSortRequest{
		TaskId: 43, RunId: 1, JobId: 7, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 100, IndexId: 7, Vchannel: "v0", Schema: scanSchema, CutTimestamp: 500,
		StagingSstBasePath: stagingBase, OutputSstId: 99, StorageConfig: storageCfg,
		Segments: []*pkindexpb.SegmentScanInput{{SegmentId: 555, PartitionId: 10, ManifestPath: dupManifest}},
	}
	scanPayload, err := proto.Marshal(scanReq)
	require.NoError(t, err)
	status, err = node.CreateTask(ctx, &workerpb.CreateTaskRequest{
		Properties: pkUniqueProps(taskcommon.PKScanSort, 43, 1, 8),
		Payload:    scanPayload,
	})
	require.NoError(t, err)
	require.True(t, merr.Ok(status), "%v", status)

	var scanResp *workerpb.QueryTaskResponse
	require.Eventually(t, func() bool {
		var qErr error
		scanResp, qErr = node.QueryTask(ctx, &workerpb.QueryTaskRequest{
			Properties: pkUniqueProps(taskcommon.PKScanSort, 43, 1, 8),
		})
		if qErr != nil || !merr.Ok(scanResp.GetStatus()) {
			return false
		}
		s, sErr := taskcommon.NewProperties(scanResp.GetProperties()).GetTaskState()
		return sErr == nil && s == taskcommon.Failed
	}, 10*time.Second, 10*time.Millisecond)
	require.True(t, merr.Ok(scanResp.GetStatus()), "outer QueryTaskResponse.Status MUST be Success on PKScanSort Failed(704)")
	scanInner := &pkindexpb.PKScanSortResult{}
	require.NoError(t, proto.Unmarshal(scanResp.GetPayload(), scanInner))
	require.Equal(t, int32(704), scanInner.GetStatus().GetCode())
	require.Equal(t, "true", scanInner.GetStatus().GetExtraInfo()["is_input_error"])
	require.False(t, scanInner.GetRetriable())
}

func TestPKUniqueCMEKRegistrationAndEndToEndPlanSplitRangeMerge(t *testing.T) {
	const (
		ezID   int64 = 91
		collID int64 = 606
	)
	ctx := context.Background()
	rawKey := base64.StdEncoding.EncodeToString([]byte("dn-unique-ezk-key"))
	pluginCtx := []*commonpb.KeyValuePair{{
		Key:   hookutil.CipherConfigUnsafeEZK,
		Value: fmt.Sprintf("%d:%s", ezID, rawKey),
	}}

	t.Run("rejects missing EZK, nil cipher plugin, and negative ez_id", func(t *testing.T) {
		restore := hookutil.SetTestCipher(nil)
		defer restore()

		node := newPKUniqueTestNode(t, nil)
		baseReq := &pkindexpb.PKPlanSplitRequest{
			TaskId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			CollectionId: collID, Vchannel: "v0", StagingSstBasePath: "b", TargetReducers: 2,
			StorageConfig: &indexpb.StorageConfig{StorageType: "local"},
		}

		// Positive ez_id without plugin_context -> ErrServiceUnavailable.
		req1 := proto.Clone(baseReq).(*pkindexpb.PKPlanSplitRequest)
		req1.CipherContext = &pkindexpb.CipherContext{EzId: ezID}
		p1, _ := proto.Marshal(req1)
		st, err := node.CreateTask(ctx, &workerpb.CreateTaskRequest{Properties: pkUniqueProps(taskcommon.PKPlanSplit, 1, 1, 1), Payload: p1})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(st), merr.ErrServiceUnavailable)

		// Present plugin_context with nil cipher plugin -> ErrServiceUnavailable.
		req2 := proto.Clone(baseReq).(*pkindexpb.PKPlanSplitRequest)
		req2.CipherContext = &pkindexpb.CipherContext{EzId: ezID, PluginContext: pluginCtx}
		p2, _ := proto.Marshal(req2)
		st, err = node.CreateTask(ctx, &workerpb.CreateTaskRequest{Properties: pkUniqueProps(taskcommon.PKPlanSplit, 1, 1, 1), Payload: p2})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(st), merr.ErrServiceUnavailable)

		// Negative ez_id -> ErrServiceInternal.
		req3 := proto.Clone(baseReq).(*pkindexpb.PKPlanSplitRequest)
		req3.CipherContext = &pkindexpb.CipherContext{EzId: -3}
		p3, _ := proto.Marshal(req3)
		st, err = node.CreateTask(ctx, &workerpb.CreateTaskRequest{Properties: pkUniqueProps(taskcommon.PKPlanSplit, 1, 1, 1), Payload: p3})
		require.NoError(t, err)
		require.ErrorIs(t, merr.Error(st), merr.ErrServiceInternal)
	})

	t.Run("cold datanode registers EZ via CipherContext and executes PlanSplit + RangeMerge", func(t *testing.T) {
		root := t.TempDir()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
		stagingBase := filepath.Join(root, "staging")
		sstBase := filepath.Join(root, "sst")

		// Upstream cipher encrypts two Coarse-SSTs.
		upstreamCipher := newDNTestHookCipher()
		require.NoError(t, upstreamCipher.Init(map[string]string{
			hookutil.CipherConfigCreateEZ:  strconv.FormatInt(ezID, 10),
			hookutil.CipherConfigUnsafeEZK: rawKey,
		}))
		uploadStore := objstore.New(cm, objstore.WithCipher(pkindex.AdaptHookCipher(upstreamCipher))).
			ForScope(pkindex.CipherScope{EzID: ezID, CollectionID: collID})

		ref1 := writeDNCoarseSST(t, uploadStore, stagingBase, 1, []int64{1, 3, 5, 7, 9}, 10)
		ref2 := writeDNCoarseSST(t, uploadStore, stagingBase, 2, []int64{2, 4, 6, 8, 10}, 20)

		// Cold DataNode starts WITHOUT ezID registered in its cipher.
		coldCipher := newDNTestHookCipher()
		coldCipher.edekMap = upstreamCipher.edekMap
		restore := hookutil.SetTestCipher(coldCipher)
		defer restore()

		node := newPKUniqueTestNode(t, pkindexStorageFactoryFunc(func(context.Context, *indexpb.StorageConfig) (storage.ChunkManager, error) {
			return cm, nil
		}))
		storageCfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
		cipherCtx := &pkindexpb.CipherContext{EzId: ezID, PluginContext: pluginCtx}

		// 1. PlanSplit
		psReq := &pkindexpb.PKPlanSplitRequest{
			TaskId: 10, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			CollectionId: collID, Vchannel: "v0", StagingSstBasePath: stagingBase,
			CoarseSsts: []*pkindexpb.SSTRef{ref1, ref2}, TargetReducers: 2,
			StorageConfig: storageCfg, CipherContext: cipherCtx,
		}
		psPayload, err := proto.Marshal(psReq)
		require.NoError(t, err)
		st, err := node.CreateTask(ctx, &workerpb.CreateTaskRequest{
			Properties: pkUniqueProps(taskcommon.PKPlanSplit, 10, 1, 1),
			Payload:    psPayload,
		})
		require.NoError(t, err)
		require.True(t, merr.Ok(st), "%v", st)

		var psResp *workerpb.QueryTaskResponse
		require.Eventually(t, func() bool {
			psResp, err = node.QueryTask(ctx, &workerpb.QueryTaskRequest{
				Properties: pkUniqueProps(taskcommon.PKPlanSplit, 10, 1, 1),
			})
			if err != nil || !merr.Ok(psResp.GetStatus()) {
				return false
			}
			s, sErr := taskcommon.NewProperties(psResp.GetProperties()).GetTaskState()
			return sErr == nil && s == taskcommon.Finished
		}, 10*time.Second, 10*time.Millisecond)
		psResult := &pkindexpb.PKPlanSplitResult{}
		require.NoError(t, proto.Unmarshal(psResp.GetPayload(), psResult))
		require.GreaterOrEqual(t, psResult.GetEffectiveReducers(), int32(1))

		// 2. RangeMerge (single full range)
		rmReq := &pkindexpb.PKRangeMergeRequest{
			TaskId: 11, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			CollectionId: collID, IndexId: 1, Vchannel: "v0", StagingSstBasePath: stagingBase,
			CoarseSsts:  []*pkindexpb.SSTRef{ref1, ref2},
			SstBasePath: sstBase, SortedRunId: 1, OutputIdBegin: 200, OutputIdEnd: 210, TargetFileSize: 1 << 20,
			StorageConfig: storageCfg, CipherContext: cipherCtx,
		}
		rmPayload, err := proto.Marshal(rmReq)
		require.NoError(t, err)
		st, err = node.CreateTask(ctx, &workerpb.CreateTaskRequest{
			Properties: pkUniqueProps(taskcommon.PKRangeMerge, 11, 1, 8),
			Payload:    rmPayload,
		})
		require.NoError(t, err)
		require.True(t, merr.Ok(st), "%v", st)

		var rmResp *workerpb.QueryTaskResponse
		require.Eventually(t, func() bool {
			rmResp, err = node.QueryTask(ctx, &workerpb.QueryTaskRequest{
				Properties: pkUniqueProps(taskcommon.PKRangeMerge, 11, 1, 8),
			})
			if err != nil || !merr.Ok(rmResp.GetStatus()) {
				return false
			}
			s, sErr := taskcommon.NewProperties(rmResp.GetProperties()).GetTaskState()
			return sErr == nil && s == taskcommon.Finished
		}, 10*time.Second, 10*time.Millisecond)

		rmResult := &pkindexpb.PKRangeMergeResult{}
		require.NoError(t, proto.Unmarshal(rmResp.GetPayload(), rmResult))
		require.Len(t, rmResult.GetRBaseOutputs(), 1)
		outRef := rmResult.GetRBaseOutputs()[0]
		require.EqualValues(t, 10, outRef.GetNumEntries())
		require.EqualValues(t, 1, outRef.GetSortedRunId())

		// Verify encrypted R_base output on disk has PKSSTENC magic.
		raw, err := cm.Read(ctx, pkindex.SSTKey(sstBase, outRef.GetId()))
		require.NoError(t, err)
		require.True(t, bytes.HasPrefix(raw, []byte(pkindex.SSTEnvelopeMagic)))
	})
}

func TestPKUniqueQuerySlotAndNotInitialized(t *testing.T) {
	gate := make(chan struct{})
	factory := pkindexStorageFactoryFunc(func(ctx context.Context, _ *indexpb.StorageConfig) (storage.ChunkManager, error) {
		select {
		case <-gate:
			return nil, merr.WrapErrServiceUnavailableMsg("done")
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	node := newPKUniqueTestNode(t, factory)
	ctx := context.Background()

	idle, err := node.QuerySlot(ctx, &datapb.QuerySlotRequest{})
	require.NoError(t, err)
	require.True(t, idle.GetIdle())

	// Submit a PKScanSort task (slot=5, cpu=2, mem=64MiB).
	scanReq := &pkindexpb.PKScanSortRequest{
		TaskId: 1, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 1, Vchannel: "v0",
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		}},
		StagingSstBasePath: "staging", OutputSstId: 1,
		StorageConfig: &indexpb.StorageConfig{StorageType: "local"},
		Segments:      []*pkindexpb.SegmentScanInput{{SegmentId: 1, PartitionId: 1, ManifestPath: "m"}},
	}
	payload, err := proto.Marshal(scanReq)
	require.NoError(t, err)
	st, err := node.CreateTask(ctx, &workerpb.CreateTaskRequest{
		Properties: pkUniqueProps(taskcommon.PKScanSort, 1, 1, 5),
		Payload:    payload,
	})
	require.NoError(t, err)
	require.True(t, merr.Ok(st), "%v", st)

	busy, err := node.QuerySlot(ctx, &datapb.QuerySlotRequest{})
	require.NoError(t, err)
	require.Equal(t, idle.GetAvailableSlots()-5, busy.GetAvailableSlots())
	require.Equal(t, idle.GetAvailableCpu()-2, busy.GetAvailableCpu())
	require.Equal(t, max(idle.GetAvailableMemory()-(64<<20), 0), busy.GetAvailableMemory())
	require.False(t, busy.GetIdle())

	close(gate)
	require.Eventually(t, func() bool {
		resp, qErr := node.QuerySlot(ctx, &datapb.QuerySlotRequest{})
		return qErr == nil && resp.GetAvailableSlots() == idle.GetAvailableSlots() && resp.GetIdle()
	}, 10*time.Second, 10*time.Millisecond)

	// Not-initialized executor rejects Create/Query/Drop cleanly with ErrServiceNotReady.
	node.pkUniqueExecutor = nil
	require.Zero(t, node.pkUniqueSlots())
	require.True(t, node.pkUniqueResource().IsZero())

	st, err = node.CreateTask(ctx, &workerpb.CreateTaskRequest{
		Properties: pkUniqueProps(taskcommon.PKScanSort, 1, 1, 5),
		Payload:    payload,
	})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(st), merr.ErrServiceNotReady)

	qResp, err := node.QueryTask(ctx, &workerpb.QueryTaskRequest{
		Properties: pkUniqueProps(taskcommon.PKScanSort, 2, 1, 5),
	})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(qResp.GetStatus()), merr.ErrServiceNotReady)

	dSt, err := node.DropTask(ctx, &workerpb.DropTaskRequest{
		Properties: pkUniqueProps(taskcommon.PKScanSort, 2, 1, 5),
	})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(dSt), merr.ErrServiceNotReady)

	// Sanity check ConfigFromParams defaults.
	cfg := pkunique.ConfigFromParams()
	require.Contains(t, cfg.LocalRoot, filepath.Join(common.PKIndexPath, "_unique"))
}
