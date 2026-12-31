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

package unique

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"path"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/objstore"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type testRow struct {
	rowID   int64
	ts      int64
	pkInt   int64
	pkStr   string
	ttlUSec int64
}

func makeInt64TestSchema(withTTL bool) *schemapb.CollectionSchema {
	fields := []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{
			FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
		},
	}
	if withTTL {
		fields = append(fields, &schemapb.FieldSchema{
			FieldID:  102,
			Name:     "ttl_ts",
			DataType: schemapb.DataType_Timestamptz,
		})
	}
	return &schemapb.CollectionSchema{
		Name:   "test_unique_int64",
		Fields: fields,
	}
}

func makeVarCharTestSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "test_unique_varchar",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{
				FieldID: 100, Name: "pk", DataType: schemapb.DataType_VarChar, IsPrimaryKey: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "4096"}},
			},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
			},
		},
	}
}

func writeV3Segment(
	t *testing.T,
	root string,
	cfg *indexpb.StorageConfig,
	schema *schemapb.CollectionSchema,
	collID, partID, segID int64,
	rows []testRow,
	l1Deletes []storage.PrimaryKey,
	l1DelTss []uint64,
) string {
	t.Helper()
	ctx := context.Background()
	w, err := storage.NewBinlogRecordWriter(
		ctx, collID, partID, segID, schema,
		allocator.NewLocalAllocator(1000+segID*100, 1<<20),
		1<<20, int64(len(rows)),
		storage.WithVersion(storage.StorageV3),
		storage.WithStorageConfig(cfg),
	)
	require.NoError(t, err)

	arrowSchema, err := storage.ConvertToArrowSchema(schema, true)
	require.NoError(t, err)
	rb := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer rb.Release()

	field2Col := make(map[storage.FieldID]int, len(schema.GetFields()))
	for idx, f := range schema.GetFields() {
		field2Col[f.GetFieldID()] = idx
		switch f.GetFieldID() {
		case common.RowIDField:
			b := rb.Field(idx).(*array.Int64Builder)
			for _, r := range rows {
				b.Append(r.rowID)
			}
		case common.TimeStampField:
			b := rb.Field(idx).(*array.Int64Builder)
			for _, r := range rows {
				b.Append(r.ts)
			}
		case 100:
			switch f.GetDataType() {
			case schemapb.DataType_Int64:
				b := rb.Field(idx).(*array.Int64Builder)
				for _, r := range rows {
					b.Append(r.pkInt)
				}
			case schemapb.DataType_VarChar:
				b := rb.Field(idx).(*array.StringBuilder)
				for _, r := range rows {
					b.Append(r.pkStr)
				}
			}
		case 101:
			b := rb.Field(idx).(*array.FixedSizeBinaryBuilder)
			vec := make([]byte, 4*4)
			for range rows {
				b.Append(vec)
			}
		case 102:
			b := rb.Field(idx).(*array.Int64Builder)
			for _, r := range rows {
				b.Append(r.ttlUSec)
			}
		default:
			t.Fatalf("unexpected field ID %d", f.GetFieldID())
		}
	}
	rec := storage.NewSimpleArrowRecord(rb.NewRecord(), field2Col)
	defer rec.Release()
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())
	_, _, _, manifestPath, _ := w.GetLogs()
	require.NotEmpty(t, manifestPath)

	if len(l1Deletes) > 0 {
		basePath, _, err := packed.UnmarshalManifestPath(manifestPath)
		require.NoError(t, err)
		pkType := schema.GetFields()[2].GetDataType()
		deltaPath := metautil.BuildDeltaLogPathV3(basePath, 9000+segID)
		dw, err := storage.NewDeltalogWriter(
			ctx, collID, partID, segID, 9000+segID, pkType, deltaPath,
			storage.WithVersion(storage.StorageV2),
			storage.WithStorageConfig(cfg),
		)
		require.NoError(t, err)
		dRec, _, _, err := storage.BuildDeleteRecord(l1Deletes, l1DelTss)
		require.NoError(t, err)
		require.NoError(t, dw.Write(dRec))
		dRec.Release()
		require.NoError(t, dw.Close())

		manifestPath, err = packed.CommitManifestUpdates(manifestPath, cfg, &packed.ManifestUpdates{
			DeltaLogs: []packed.DeltaLogEntry{{Path: deltaPath, NumEntries: int64(len(l1Deletes))}},
		})
		require.NoError(t, err)
	}
	_ = root
	return manifestPath
}

func writeV3L0Manifest(
	t *testing.T,
	root string,
	cfg *indexpb.StorageConfig,
	collID, partID, segID, logID int64,
	pkType schemapb.DataType,
	pks []storage.PrimaryKey,
	tss []uint64,
) *pkindexpb.L0DeltaInput {
	t.Helper()
	ctx := context.Background()
	l0Base := path.Join(root, "insert_log", strconv.FormatInt(collID, 10), strconv.FormatInt(partID, 10), strconv.FormatInt(segID, 10))
	deltaPath := metautil.BuildDeltaLogPathV3(l0Base, logID)
	dw, err := storage.NewDeltalogWriter(
		ctx, collID, partID, segID, logID, pkType, deltaPath,
		storage.WithVersion(storage.StorageV2),
		storage.WithStorageConfig(cfg),
	)
	require.NoError(t, err)
	dRec, _, _, err := storage.BuildDeleteRecord(pks, tss)
	require.NoError(t, err)
	require.NoError(t, dw.Write(dRec))
	dRec.Release()
	require.NoError(t, dw.Close())

	manifestPath, err := packed.CommitManifestUpdates(
		packed.MarshalManifestPath(l0Base, packed.ManifestEarliest),
		cfg,
		&packed.ManifestUpdates{
			DeltaLogs: []packed.DeltaLogEntry{{Path: deltaPath, NumEntries: int64(len(pks))}},
		},
	)
	require.NoError(t, err)
	return &pkindexpb.L0DeltaInput{
		SegmentId:    segID,
		PartitionId:  partID,
		ManifestPath: manifestPath,
	}
}

func writeV1L0Deltalog(
	t *testing.T,
	root string,
	cm storage.ChunkManager,
	collID, partID, segID, logID int64,
	pkType schemapb.DataType,
	pks []storage.PrimaryKey,
	tss []uint64,
) *pkindexpb.L0DeltaInput {
	t.Helper()
	logPath := path.Join(root, "delta_log", strconv.FormatInt(collID, 10), strconv.FormatInt(partID, 10), strconv.FormatInt(segID, 10), strconv.FormatInt(logID, 10))
	uploader := func(ctx context.Context, kvs map[string][]byte) error {
		for k, v := range kvs {
			if err := cm.Write(ctx, k, v); err != nil {
				return err
			}
		}
		return nil
	}
	dw, err := storage.NewLegacyDeltalogWriter(collID, partID, segID, logID, pkType, uploader, logPath)
	require.NoError(t, err)
	dRec, _, _, err := storage.BuildDeleteRecord(pks, tss)
	require.NoError(t, err)
	require.NoError(t, dw.Write(dRec))
	dRec.Release()
	require.NoError(t, dw.Close())
	return &pkindexpb.L0DeltaInput{
		SegmentId:   segID,
		PartitionId: partID,
		Deltalogs: []*datapb.FieldBinlog{{
			FieldID: 0,
			Binlogs: []*datapb.Binlog{{
				LogID:      logID,
				LogPath:    logPath,
				EntriesNum: int64(len(pks)),
			}},
		}},
	}
}

// testUniqueHookCipher is an in-memory XOR cipher implementing hook.Cipher for CMEK tests.
type testUniqueHookCipher struct {
	mu      sync.Mutex
	ezKeys  map[int64]string
	edekMap map[string]byte
	nextID  int
}

func newTestUniqueHookCipher() *testUniqueHookCipher {
	return &testUniqueHookCipher{
		ezKeys:  make(map[int64]string),
		edekMap: make(map[string]byte),
	}
}

func (c *testUniqueHookCipher) Init(params map[string]string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ezStr, ok := params[hookutil.CipherConfigCreateEZ]; ok {
		ezID, err := strconv.ParseInt(ezStr, 10, 64)
		if err != nil {
			return err
		}
		c.ezKeys[ezID] = params[hookutil.CipherConfigUnsafeEZK]
	}
	return nil
}

func (c *testUniqueHookCipher) GetEncryptor(ezID, collID int64) (hook.Encryptor, []byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ezKeys[ezID] == "" {
		return nil, nil, errors.Newf("ez %d not registered", ezID)
	}
	c.nextID++
	edek := []byte(fmt.Sprintf("unique-edek-%d-%d-%d", ezID, collID, c.nextID))
	mask := 0x5a ^ byte(c.nextID)
	if mask == 0 {
		mask = 0x3c
	}
	c.edekMap[string(edek)] = mask
	return xorEncDec{mask: mask}, edek, nil
}

func (c *testUniqueHookCipher) GetDecryptor(ezID, _ int64, safeKey []byte) (hook.Decryptor, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ezKeys[ezID] == "" {
		return nil, errors.Newf("ez %d not registered", ezID)
	}
	mask, ok := c.edekMap[string(safeKey)]
	if !ok {
		return nil, errors.Newf("unknown edek %q", string(safeKey))
	}
	return xorEncDec{mask: mask}, nil
}

func (c *testUniqueHookCipher) GetUnsafeKey(ezID, _ int64) []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := c.ezKeys[ezID]
	if k == "" {
		return nil
	}
	return []byte(k)
}

type xorEncDec struct{ mask byte }

func (x xorEncDec) Encrypt(plain []byte) ([]byte, error) {
	out := make([]byte, len(plain))
	for i, b := range plain {
		out[i] = b ^ x.mask
	}
	return out, nil
}

func (x xorEncDec) Decrypt(cipher []byte) ([]byte, error) {
	return x.Encrypt(cipher)
}

func readAllSSTEntries(t *testing.T, store pkindex.ReadableStore, key string, expectedSize int64) (map[string]codec.PKEntry, map[string]string) {
	t.Helper()
	readable, err := store.OpenReadable(context.Background(), key, expectedSize)
	require.NoError(t, err)
	reader, err := sst.OpenReaderFromReadable(key, readable, nil, sst.ExpectSize(expectedSize))
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()

	entries := make(map[string]codec.PKEntry)
	err = reader.Iter(func(k, v []byte) error {
		e, decErr := codec.DecodePKEntry(v)
		if decErr != nil {
			return decErr
		}
		entries[string(k)] = e
		return nil
	})
	require.NoError(t, err)
	props := make(map[string]string, len(reader.UserProperties()))
	for k, v := range reader.UserProperties() {
		props[k] = v
	}
	return entries, props
}

func waitScanSortTerminal(t *testing.T, exec *Executor, clusterID string, taskID int64) (taskcommon.State, string, *pkindexpb.PKScanSortResult) {
	t.Helper()
	var (
		state  taskcommon.State
		reason string
		res    *pkindexpb.PKScanSortResult
	)
	require.Eventually(t, func() bool {
		var ok bool
		state, reason, res, ok = exec.QueryScanSort(clusterID, taskID)
		return ok && state != taskcommon.InProgress
	}, 15*time.Second, 10*time.Millisecond)
	return state, reason, res
}

func TestScanSortInt64WithCrossPartitionL0AndCutBoundaryAndTTLDisabled(t *testing.T) {
	paramtable.Init()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	store := objstore.New(cm)
	schema := makeInt64TestSchema(true)

	const (
		collID int64  = 100
		part1  int64  = 10
		part2  int64  = 20
		cutTs  uint64 = 500
	)
	// Expired TTL value (year 2000 in microseconds) — must NOT drop rows when WithDisableTTLFilter(true).
	expiredTTL := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()

	// Segment 1 (part1):
	//  - PK 1 (ts=100): kept (deleted only by L1 delete at ts=600 > cutTs -> ignored!)
	//  - PK 2 (ts=100): deleted by L1 delete at ts=200 <= cutTs
	//  - PK 3 (ts=200): kept (L1 delete at ts=200 == insert ts -> upsert keeps row!)
	//  - PK 4 (ts=100): deleted by part1-scoped V3 L0 delete (ts=300)
	//  - PK 5 (ts=100): deleted by AllPartitions V3 L0 delete (ts=400)
	//  - PK 6 (ts=100): kept (part2-scoped V1 L0 delete for PK 6 must NOT touch part1!)
	//  - PK 7 (ts=600): skipped by defensive cut_timestamp guard (ts > cutTs)
	seg1Manifest := writeV3Segment(t, root, cfg, schema, collID, part1, 1001,
		[]testRow{
			{rowID: 1, ts: 100, pkInt: 1, ttlUSec: expiredTTL},
			{rowID: 2, ts: 100, pkInt: 2, ttlUSec: expiredTTL},
			{rowID: 3, ts: 200, pkInt: 3, ttlUSec: expiredTTL},
			{rowID: 4, ts: 100, pkInt: 4, ttlUSec: expiredTTL},
			{rowID: 5, ts: 100, pkInt: 5, ttlUSec: expiredTTL},
			{rowID: 6, ts: 100, pkInt: 6, ttlUSec: expiredTTL},
			{rowID: 7, ts: 600, pkInt: 7, ttlUSec: expiredTTL},
		},
		[]storage.PrimaryKey{
			storage.NewInt64PrimaryKey(1),
			storage.NewInt64PrimaryKey(2),
			storage.NewInt64PrimaryKey(3),
		},
		[]uint64{600, 200, 200},
	)

	// Segment 2 (part2, import segment with commit_timestamp=350):
	//  - PK 4 (row_ts=50, effectiveTs=350): kept! (part1 L0 delete at ts=300 is scoped to part1 AND < effectiveTs)
	//  - PK 5 (row_ts=50, effectiveTs=350): deleted by AllPartitions V3 L0 delete at ts=400 (> 350)
	//  - PK 6 (row_ts=50, effectiveTs=350): deleted by part2-scoped V1 L0 delete at ts=450 (> 350)
	//  - PK 8 (row_ts=50, effectiveTs=350): kept (part2 V1 L0 delete at ts=300 < commitTs=350 -> pre-commit delete ignored!)
	seg2Manifest := writeV3Segment(t, root, cfg, schema, collID, part2, 1002,
		[]testRow{
			{rowID: 11, ts: 50, pkInt: 4, ttlUSec: expiredTTL},
			{rowID: 12, ts: 50, pkInt: 5, ttlUSec: expiredTTL},
			{rowID: 13, ts: 50, pkInt: 6, ttlUSec: expiredTTL},
			{rowID: 14, ts: 50, pkInt: 8, ttlUSec: expiredTTL},
		},
		nil, nil,
	)

	// Segment 3 (part1): all rows deleted -> reports LiveRowsPerSeg[1003] = 0.
	seg3Manifest := writeV3Segment(t, root, cfg, schema, collID, part1, 1003,
		[]testRow{
			{rowID: 21, ts: 100, pkInt: 99, ttlUSec: expiredTTL},
		},
		[]storage.PrimaryKey{storage.NewInt64PrimaryKey(99)},
		[]uint64{250},
	)

	// L0 inputs: V3 manifest part1, V3 manifest AllPartitions, V1 legacy part2.
	l0Part1 := writeV3L0Manifest(t, root, cfg, collID, part1, 2001, 7001, schemapb.DataType_Int64,
		[]storage.PrimaryKey{storage.NewInt64PrimaryKey(4)}, []uint64{300})
	l0All := writeV3L0Manifest(t, root, cfg, collID, common.AllPartitionsID, 2002, 7002, schemapb.DataType_Int64,
		[]storage.PrimaryKey{storage.NewInt64PrimaryKey(5)}, []uint64{400})
	l0Part2V1 := writeV1L0Deltalog(t, root, cm, collID, part2, 2003, 7003, schemapb.DataType_Int64,
		[]storage.PrimaryKey{storage.NewInt64PrimaryKey(6), storage.NewInt64PrimaryKey(8)},
		[]uint64{450, 300})

	exec, err := New(context.Background(), Config{
		LocalRoot:           filepath.Join(t.TempDir(), "pk_index", "_unique"),
		ScanSortParallelism: 2,
		TerminalTaskTTL:     time.Minute,
	}, func(context.Context, *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
		return store, cm, nil
	})
	require.NoError(t, err)
	defer exec.Close()

	stagingBase := filepath.Join(root, "pk_index", "_staging", "100", "50", "v0", "backfill")
	req := &pkindexpb.PKScanSortRequest{
		TaskId:             1,
		RunId:              1,
		JobId:              50,
		Mode:               pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId:       collID,
		IndexId:            50,
		Vchannel:           "v0",
		Schema:             schema,
		CutTimestamp:       cutTs,
		StagingSstBasePath: stagingBase,
		OutputSstId:        901,
		AnchorSampleBytes:  64,
		AnchorMaxBytes:     4096,
		StorageConfig:      cfg,
		Segments: []*pkindexpb.SegmentScanInput{
			{SegmentId: 1001, PartitionId: part1, ManifestPath: seg1Manifest},
			{SegmentId: 1002, PartitionId: part2, ManifestPath: seg2Manifest, CommitTimestamp: 350},
			{SegmentId: 1003, PartitionId: part1, ManifestPath: seg3Manifest},
		},
		L0Segments: []*pkindexpb.L0DeltaInput{l0Part1, l0All, l0Part2V1},
	}

	require.NoError(t, exec.CreateScanSort(context.Background(), "c1", req, 8, taskcommon.Resource{CPU: 2, Memory: 256 << 20}))
	state, reason, res := waitScanSortTerminal(t, exec, "c1", 1)
	require.Equal(t, taskcommon.Finished, state, "reason=%s", reason)
	require.True(t, merr.Ok(res.GetStatus()))
	require.EqualValues(t, 5, res.GetEntriesProcessed())
	require.Equal(t, map[int64]int64{1001: 3, 1002: 2, 1003: 0}, res.GetLiveRowsPerSeg())
	require.NotNil(t, res.GetCoarseSst())
	require.EqualValues(t, 901, res.GetCoarseSst().GetId())
	require.EqualValues(t, 5, res.GetCoarseSst().GetNumEntries())

	entries, props := readAllSSTEntries(t, store, pkindex.SSTKey(stagingBase, 901), res.GetCoarseSst().GetSize())
	want := map[int64]int64{
		1: part1,
		3: part1,
		4: part2,
		6: part1,
		8: part2,
	}
	require.Len(t, entries, len(want))
	for pk, wantPart := range want {
		got, ok := entries[string(codec.EncodeInt64PK(pk))]
		require.True(t, ok, "missing expected PK %d", pk)
		require.Equal(t, wantPart, got.PartitionID, "wrong partition for PK %d", pk)
	}
	// Verify anchors embedded in UserProperties.
	pts, err := sst.DecodeAnchors(props[sst.AnchorPropertyKey])
	require.NoError(t, err)
	require.NotEmpty(t, pts)
}

func TestScanSortVarCharAndZeroLiveRowsSkipsUpload(t *testing.T) {
	paramtable.Init()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	var uploadCalls atomic.Int64
	rawStore := objstore.New(cm)

	schema := makeVarCharTestSchema()
	segManifest := writeV3Segment(t, root, cfg, schema, 200, 10, 3001,
		[]testRow{
			{rowID: 1, ts: 100, pkStr: "alpha"},
			{rowID: 2, ts: 100, pkStr: "beta"},
			{rowID: 3, ts: 100, pkStr: "gamma"},
		},
		[]storage.PrimaryKey{storage.NewVarCharPrimaryKey("beta")},
		[]uint64{200},
	)
	l0Del := writeV3L0Manifest(t, root, cfg, 200, common.AllPartitionsID, 3002, 7100, schemapb.DataType_VarChar,
		[]storage.PrimaryKey{storage.NewVarCharPrimaryKey("alpha"), storage.NewVarCharPrimaryKey("gamma")},
		[]uint64{250, 250},
	)

	// Subtest 1: VarChar PK live scan (only "beta" deleted by L1).
	t.Run("varchar live scan", func(t *testing.T) {
		exec, err := New(context.Background(), Config{
			LocalRoot:           filepath.Join(t.TempDir(), "pk_index", "_unique"),
			ScanSortParallelism: 1,
			TerminalTaskTTL:     time.Minute,
		}, func(context.Context, *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
			return rawStore, cm, nil
		})
		require.NoError(t, err)
		defer exec.Close()

		stagingBase := filepath.Join(root, "pk_index", "_staging", "200", "1", "v0", "backfill")
		req := &pkindexpb.PKScanSortRequest{
			TaskId:             10,
			RunId:              1,
			JobId:              1,
			Mode:               pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			CollectionId:       200,
			Vchannel:           "v0",
			Schema:             schema,
			CutTimestamp:       500,
			StagingSstBasePath: stagingBase,
			OutputSstId:        910,
			StorageConfig:      cfg,
			Segments:           []*pkindexpb.SegmentScanInput{{SegmentId: 3001, PartitionId: 10, ManifestPath: segManifest}},
		}
		require.NoError(t, exec.CreateScanSort(context.Background(), "c1", req, 8, taskcommon.Resource{}))
		state, reason, res := waitScanSortTerminal(t, exec, "c1", 10)
		require.Equal(t, taskcommon.Finished, state, "reason=%s", reason)
		require.EqualValues(t, 2, res.GetEntriesProcessed())
		entries, _ := readAllSSTEntries(t, rawStore, pkindex.SSTKey(stagingBase, 910), res.GetCoarseSst().GetSize())
		require.Equal(t, map[string]codec.PKEntry{
			"alpha": {PartitionID: 10},
			"gamma": {PartitionID: 10},
		}, entries)
	})

	// Subtest 2: 0 live rows -> CoarseSst == nil and 0 UploadFile calls.
	t.Run("zero live rows skips upload", func(t *testing.T) {
		uploadCalls.Store(0)
		wrapper := &uploadHookStore{Store: rawStore, onUpload: func() { uploadCalls.Add(1) }}
		exec, err := New(context.Background(), Config{
			LocalRoot:           filepath.Join(t.TempDir(), "pk_index", "_unique"),
			ScanSortParallelism: 1,
			TerminalTaskTTL:     time.Minute,
		}, func(context.Context, *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
			return wrapper, cm, nil
		})
		require.NoError(t, err)
		defer exec.Close()

		stagingBase := filepath.Join(root, "pk_index", "_staging", "200", "2", "v0", "backfill")
		req := &pkindexpb.PKScanSortRequest{
			TaskId:             11,
			RunId:              1,
			JobId:              2,
			Mode:               pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			CollectionId:       200,
			Vchannel:           "v0",
			Schema:             schema,
			CutTimestamp:       500,
			StagingSstBasePath: stagingBase,
			OutputSstId:        911,
			StorageConfig:      cfg,
			Segments:           []*pkindexpb.SegmentScanInput{{SegmentId: 3001, PartitionId: 10, ManifestPath: segManifest}},
			L0Segments:         []*pkindexpb.L0DeltaInput{l0Del},
		}
		require.NoError(t, exec.CreateScanSort(context.Background(), "c1", req, 8, taskcommon.Resource{}))
		state, reason, res := waitScanSortTerminal(t, exec, "c1", 11)
		require.Equal(t, taskcommon.Finished, state, "reason=%s", reason)
		require.Nil(t, res.GetCoarseSst())
		require.Zero(t, res.GetEntriesProcessed())
		require.Equal(t, map[int64]int64{3001: 0}, res.GetLiveRowsPerSeg())
		require.Zero(t, uploadCalls.Load(), "0 live rows must not upload an empty SST")
	})
}

type uploadHookStore struct {
	Store
	onUpload func()
}

func (s *uploadHookStore) UploadFile(ctx context.Context, key, p string) error {
	if s.onUpload != nil {
		s.onUpload()
	}
	return s.Store.UploadFile(ctx, key, p)
}

func (s *uploadHookStore) ForScope(scope pkindex.CipherScope) pkindex.Store {
	scoped := pkindex.ScopeStore(s.Store, scope)
	if st, ok := scoped.(Store); ok {
		return &uploadHookStore{Store: st, onUpload: s.onUpload}
	}
	return scoped
}

func TestScanSortExternalSortSpillAndDuplicateFailFast(t *testing.T) {
	paramtable.Init()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	store := objstore.New(cm)
	schema := makeInt64TestSchema(false)

	// Build 2 segments with 30 unique keys interleaved across segments, then force
	// tiny ScanSortMemoryBudget = 256 bytes so multiple run SSTs spill to disk.
	var rows1, rows2 []testRow
	for i := int64(0); i < 15; i++ {
		rows1 = append(rows1, testRow{rowID: i + 1, ts: 100, pkInt: i * 2})
		rows2 = append(rows2, testRow{rowID: 100 + i, ts: 100, pkInt: i*2 + 1})
	}
	seg1 := writeV3Segment(t, root, cfg, schema, 300, 10, 4001, rows1, nil, nil)
	seg2 := writeV3Segment(t, root, cfg, schema, 300, 20, 4002, rows2, nil, nil)

	// Segment 3 duplicates PK=4 (which is in seg1, spilled to an earlier run).
	segDupCrossRun := writeV3Segment(t, root, cfg, schema, 300, 20, 4003,
		[]testRow{{rowID: 201, ts: 100, pkInt: 999}, {rowID: 202, ts: 100, pkInt: 4}}, nil, nil)

	// Segment 4 has an intra-buffer duplicate PK=77.
	segDupIntraBuf := writeV3Segment(t, root, cfg, schema, 300, 10, 4004,
		[]testRow{{rowID: 301, ts: 100, pkInt: 77}, {rowID: 302, ts: 100, pkInt: 77}}, nil, nil)

	exec, err := New(context.Background(), Config{
		LocalRoot:            filepath.Join(t.TempDir(), "pk_index", "_unique"),
		ScanSortParallelism:  2,
		ScanSortMemoryBudget: 256, // forces multiple spill runs
		TerminalTaskTTL:      time.Minute,
	}, func(context.Context, *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
		return store, cm, nil
	})
	require.NoError(t, err)
	defer exec.Close()

	stagingBase := filepath.Join(root, "pk_index", "_staging", "300", "1", "v0", "backfill")

	t.Run("multi-run spill clean merge", func(t *testing.T) {
		req := &pkindexpb.PKScanSortRequest{
			TaskId: 1, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			CollectionId: 300, Vchannel: "v0", Schema: schema, CutTimestamp: 500,
			StagingSstBasePath: stagingBase, OutputSstId: 920, StorageConfig: cfg,
			Segments: []*pkindexpb.SegmentScanInput{
				{SegmentId: 4001, PartitionId: 10, ManifestPath: seg1},
				{SegmentId: 4002, PartitionId: 20, ManifestPath: seg2},
			},
		}
		require.NoError(t, exec.CreateScanSort(context.Background(), "c1", req, 8, taskcommon.Resource{}))
		state, reason, res := waitScanSortTerminal(t, exec, "c1", 1)
		require.Equal(t, taskcommon.Finished, state, "reason=%s", reason)
		require.EqualValues(t, 30, res.GetEntriesProcessed())
		entries, _ := readAllSSTEntries(t, store, pkindex.SSTKey(stagingBase, 920), res.GetCoarseSst().GetSize())
		require.Len(t, entries, 30)
		for i := int64(0); i < 30; i++ {
			wantPart := int64(10)
			if i%2 == 1 {
				wantPart = 20
			}
			require.Equal(t, wantPart, entries[string(codec.EncodeInt64PK(i))].PartitionID)
		}
	})

	t.Run("cross-run duplicate PK fails fast with 704", func(t *testing.T) {
		req := &pkindexpb.PKScanSortRequest{
			TaskId: 2, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			CollectionId: 300, Vchannel: "v0", Schema: schema, CutTimestamp: 500,
			StagingSstBasePath: stagingBase, OutputSstId: 921, StorageConfig: cfg,
			Segments: []*pkindexpb.SegmentScanInput{
				{SegmentId: 4001, PartitionId: 10, ManifestPath: seg1},
				{SegmentId: 4003, PartitionId: 20, ManifestPath: segDupCrossRun},
			},
		}
		require.NoError(t, exec.CreateScanSort(context.Background(), "c1", req, 8, taskcommon.Resource{}))
		state, _, res := waitScanSortTerminal(t, exec, "c1", 2)
		require.Equal(t, taskcommon.Failed, state)
		require.False(t, res.GetRetriable())
		require.Equal(t, int32(704), res.GetStatus().GetCode())
		require.Equal(t, "true", res.GetStatus().GetExtraInfo()["is_input_error"])
		require.ErrorIs(t, merr.Error(res.GetStatus()), merr.ErrDuplicatePrimaryKey)
	})

	t.Run("intra-buffer duplicate PK fails fast with 704", func(t *testing.T) {
		req := &pkindexpb.PKScanSortRequest{
			TaskId: 3, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			CollectionId: 300, Vchannel: "v0", Schema: schema, CutTimestamp: 500,
			StagingSstBasePath: stagingBase, OutputSstId: 922, StorageConfig: cfg,
			Segments: []*pkindexpb.SegmentScanInput{
				{SegmentId: 4004, PartitionId: 10, ManifestPath: segDupIntraBuf},
			},
		}
		require.NoError(t, exec.CreateScanSort(context.Background(), "c1", req, 8, taskcommon.Resource{}))
		state, _, res := waitScanSortTerminal(t, exec, "c1", 3)
		require.Equal(t, taskcommon.Failed, state)
		require.False(t, res.GetRetriable())
		require.Equal(t, int32(704), res.GetStatus().GetCode())
		require.ErrorIs(t, merr.Error(res.GetStatus()), merr.ErrDuplicatePrimaryKey)
	})
}

func TestScanSortCMEKPassesPluginContextAndEncryptsCoarseSST(t *testing.T) {
	paramtable.Init()
	const (
		ezID   int64 = 88
		collID int64 = 400
	)
	rawKey := base64.StdEncoding.EncodeToString([]byte("test-cmek-32-byte-secret-key-000"))

	cipher := newTestUniqueHookCipher()
	require.NoError(t, cipher.Init(map[string]string{
		hookutil.CipherConfigCreateEZ:  strconv.FormatInt(ezID, 10),
		hookutil.CipherConfigUnsafeEZK: rawKey,
	}))
	restoreCipher := hookutil.SetTestCipher(cipher)
	defer restoreCipher()

	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	store := objstore.New(cm, objstore.WithCipherProvider(func() pkindex.Cipher {
		return pkindex.AdaptHookCipher(hookutil.GetCipher())
	}))

	schema := makeVarCharTestSchema()
	segManifest := writeV3Segment(t, root, cfg, schema, collID, 10, 5001,
		[]testRow{
			{rowID: 1, ts: 100, pkStr: "secret-pk-001"},
			{rowID: 2, ts: 100, pkStr: "secret-pk-002"},
		},
		[]storage.PrimaryKey{storage.NewVarCharPrimaryKey("secret-pk-002")},
		[]uint64{200},
	)

	// Intercept StorageV3 manifest and V3 deltalog readers to verify that PKScanSort
	// passes (1) column-projected schema containing ONLY {RowID, TS, PK} (no vector field)
	// and (2) the exact decoded C++ StoragePluginContext from CipherContext, while
	// delegating to plaintext local Parquet files (unit test binary has no native
	// cipher plugin .so loaded).
	var (
		mu                  sync.Mutex
		capturedSegPlugin   *indexcgopb.StoragePluginContext
		capturedSegFields   []int64
		capturedDeltaPlugin *indexcgopb.StoragePluginContext
		origFFIPackedReader func(
			[]string, string, []packed.Fragment, *arrow.Schema, []string, int64,
			*indexpb.StorageConfig, *indexcgopb.StoragePluginContext, packed.ExternalSpecContext,
		) (*packed.FFIPackedReader, error)
	)
	manifestReaderPatch := mockey.Mock(storage.NewRecordReaderFromManifest).To(
		func(manifest string, s *schemapb.CollectionSchema, bufSize int64, sc *indexpb.StorageConfig, pc *indexcgopb.StoragePluginContext, opts ...storage.RwOption) (storage.RecordReader, error) {
			mu.Lock()
			capturedSegPlugin = pc
			for _, f := range s.GetFields() {
				capturedSegFields = append(capturedSegFields, f.GetFieldID())
			}
			mu.Unlock()
			return storage.NewManifestReader(manifest, s, bufSize, sc, nil, opts...)
		},
	).Build()
	defer manifestReaderPatch.UnPatch()

	deltaPatch := mockey.Mock(packed.NewFFIPackedReaderWithFragments).To(
		func(
			columns []string, format string, fragments []packed.Fragment, arrowSchema *arrow.Schema,
			neededColumns []string, bufSize int64, sc *indexpb.StorageConfig,
			pc *indexcgopb.StoragePluginContext, extfs packed.ExternalSpecContext,
		) (*packed.FFIPackedReader, error) {
			mu.Lock()
			capturedDeltaPlugin = pc
			mu.Unlock()
			return origFFIPackedReader(columns, format, fragments, arrowSchema, neededColumns, bufSize, sc, nil, extfs)
		},
	).Origin(&origFFIPackedReader).Build()
	defer deltaPatch.UnPatch()

	exec, err := New(context.Background(), Config{
		LocalRoot:           filepath.Join(t.TempDir(), "pk_index", "_unique"),
		ScanSortParallelism: 1,
		TerminalTaskTTL:     time.Minute,
	}, func(context.Context, *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
		return store, cm, nil
	})
	require.NoError(t, err)
	defer exec.Close()

	stagingBase := filepath.Join(root, "pk_index", "_staging", "400", "1", "v0", "backfill")
	req := &pkindexpb.PKScanSortRequest{
		TaskId:             20,
		RunId:              1,
		JobId:              1,
		Mode:               pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId:       collID,
		Vchannel:           "v0",
		Schema:             schema,
		CutTimestamp:       500,
		StagingSstBasePath: stagingBase,
		OutputSstId:        930,
		StorageConfig:      cfg,
		CipherContext: &pkindexpb.CipherContext{
			EzId: ezID,
			PluginContext: []*commonpb.KeyValuePair{{
				Key:   hookutil.CipherConfigUnsafeEZK,
				Value: fmt.Sprintf("%d:%s", ezID, rawKey),
			}},
		},
		Segments: []*pkindexpb.SegmentScanInput{{SegmentId: 5001, PartitionId: 10, ManifestPath: segManifest}},
	}

	require.NoError(t, exec.CreateScanSort(context.Background(), "c1", req, 8, taskcommon.Resource{}))
	state, reason, res := waitScanSortTerminal(t, exec, "c1", 20)
	require.Equal(t, taskcommon.Finished, state, "reason=%s", reason)
	require.EqualValues(t, 1, res.GetEntriesProcessed())
	require.NotNil(t, res.GetCoarseSst())

	// Verify column projection (only {RowID=0, TS=1, PK=100}, NO vector field 101)
	// and C++ StoragePluginContext propagation into BOTH segment and V3 deltalog readers.
	mu.Lock()
	gotSegPlugin := capturedSegPlugin
	gotSegFields := capturedSegFields
	gotDeltaPlugin := capturedDeltaPlugin
	mu.Unlock()
	require.ElementsMatch(t, []int64{common.RowIDField, common.TimeStampField, 100}, gotSegFields)
	require.NotNil(t, gotSegPlugin)
	require.Equal(t, ezID, gotSegPlugin.GetEncryptionZoneId())
	require.Equal(t, collID, gotSegPlugin.GetCollectionId())
	require.Equal(t, rawKey, gotSegPlugin.GetEncryptionKey())
	require.NotNil(t, gotDeltaPlugin)
	require.Equal(t, ezID, gotDeltaPlugin.GetEncryptionZoneId())
	require.Equal(t, collID, gotDeltaPlugin.GetCollectionId())
	require.Equal(t, rawKey, gotDeltaPlugin.GetEncryptionKey())

	// Verify uploaded Coarse-SST on disk is encrypted with Seekable PKSSTENC V1.
	coarseKey := pkindex.SSTKey(stagingBase, 930)
	rawBytes, err := cm.Read(context.Background(), coarseKey)
	require.NoError(t, err)
	require.True(t, bytes.HasPrefix(rawBytes, []byte(pkindex.SSTEnvelopeMagic)))
	require.NotContains(t, string(rawBytes), "secret-pk-001")

	// Verify it decrypts cleanly through OpenReadable with the matching CipherScope.
	scopedStore := pkindex.ScopeStore(store, pkindex.CipherScope{EzID: ezID, CollectionID: collID}).(pkindex.ReadableStore)
	entries, props := readAllSSTEntries(t, scopedStore, coarseKey, res.GetCoarseSst().GetSize())
	require.Equal(t, map[string]codec.PKEntry{"secret-pk-001": {PartitionID: 10}}, entries)
	pts, err := sst.DecodeAnchors(props[sst.AnchorPropertyKey])
	require.NoError(t, err)
	require.NotEmpty(t, pts)
}

func TestScanSortValidationAndNonV3Rejection(t *testing.T) {
	paramtable.Init()
	exec, err := New(context.Background(), Config{
		LocalRoot:       filepath.Join(t.TempDir(), "pk_index", "_unique"),
		TerminalTaskTTL: time.Minute,
	}, func(context.Context, *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
		return nil, nil, errors.New("should not run")
	})
	require.NoError(t, err)
	defer exec.Close()

	schema := makeInt64TestSchema(false)
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}

	// Missing manifest_path -> ErrOperationNotSupported.
	err = exec.CreateScanSort(context.Background(), "c1", &pkindexpb.PKScanSortRequest{
		TaskId: 1, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 1, Vchannel: "v0", Schema: schema, StagingSstBasePath: "base", OutputSstId: 1, StorageConfig: cfg,
		Segments: []*pkindexpb.SegmentScanInput{{SegmentId: 99, PartitionId: 1, ManifestPath: ""}},
	}, 8, taskcommon.Resource{})
	require.ErrorIs(t, err, merr.ErrOperationNotSupported)

	// Dedup mode -> ErrServiceUnimplemented in PR 2.
	err = exec.CreateScanSort(context.Background(), "c1", &pkindexpb.PKScanSortRequest{
		TaskId: 2, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_DEDUP,
		CollectionId: 1, Vchannel: "v0", Schema: schema, StagingSstBasePath: "base", OutputSstId: 1, StorageConfig: cfg,
		Segments: []*pkindexpb.SegmentScanInput{{SegmentId: 99, PartitionId: 1, ManifestPath: "m"}},
	}, 8, taskcommon.Resource{})
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)

	// Missing required fields -> ErrServiceInternal.
	err = exec.CreateScanSort(context.Background(), "c1", &pkindexpb.PKScanSortRequest{
		TaskId: 0, CollectionId: 0,
	}, 8, taskcommon.Resource{})
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	// Negative ez_id -> ErrServiceInternal.
	err = exec.CreateScanSort(context.Background(), "c1", &pkindexpb.PKScanSortRequest{
		TaskId: 3, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
		CollectionId: 1, Vchannel: "v0", Schema: schema, StagingSstBasePath: "base", OutputSstId: 1, StorageConfig: cfg,
		CipherContext: &pkindexpb.CipherContext{EzId: -1},
		Segments:      []*pkindexpb.SegmentScanInput{{SegmentId: 99, PartitionId: 1, ManifestPath: "m"}},
	}, 8, taskcommon.Resource{})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestScanSortV1L0ErrorClassification(t *testing.T) {
	paramtable.Init()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	store := objstore.New(cm)
	schema := makeInt64TestSchema(false)
	segManifest := writeV3Segment(t, root, cfg, schema, 500, 10, 6001,
		[]testRow{{rowID: 1, ts: 100, pkInt: 1}}, nil, nil)

	t.Run("missing V1 L0 file is non-retriable DataIntegrity", func(t *testing.T) {
		exec, err := New(context.Background(), Config{
			LocalRoot:       filepath.Join(t.TempDir(), "pk_index", "_unique"),
			TerminalTaskTTL: time.Minute,
		}, func(context.Context, *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
			return store, cm, nil
		})
		require.NoError(t, err)
		defer exec.Close()

		req := &pkindexpb.PKScanSortRequest{
			TaskId: 1, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
			CollectionId: 500, Vchannel: "v0", Schema: schema, CutTimestamp: 500,
			StagingSstBasePath: filepath.Join(root, "staging"), OutputSstId: 950, StorageConfig: cfg,
			Segments: []*pkindexpb.SegmentScanInput{{SegmentId: 6001, PartitionId: 10, ManifestPath: segManifest}},
			L0Segments: []*pkindexpb.L0DeltaInput{{
				SegmentId:   6002,
				PartitionId: common.AllPartitionsID,
				Deltalogs: []*datapb.FieldBinlog{{
					FieldID: 0,
					Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: filepath.Join(root, "does-not-exist"), EntriesNum: 1}},
				}},
			}},
		}
		require.NoError(t, exec.CreateScanSort(context.Background(), "c1", req, 8, taskcommon.Resource{}))
		state, _, res := waitScanSortTerminal(t, exec, "c1", 1)
		require.Equal(t, taskcommon.Failed, state)
		require.False(t, res.GetRetriable())
		require.ErrorIs(t, merr.Error(res.GetStatus()), merr.ErrDataIntegrity)
	})
}

func TestScanSortLoonFFIErrorClassification(t *testing.T) {
	paramtable.Init()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	store := objstore.New(cm)
	schema := makeInt64TestSchema(false)
	segManifest := writeV3Segment(t, root, cfg, schema, 501, 10, 6101,
		[]testRow{{rowID: 1, ts: 100, pkInt: 1}}, nil, nil)

	cases := []struct {
		name          string
		mockDelta     bool
		injectedErr   error
		wantRetriable bool
		wantErrTarget error
	}{
		{
			name:          "bare ErrLoonTransient from V3 record reader is retriable ErrServiceUnavailable",
			mockDelta:     false,
			injectedErr:   merr.Wrapf(objectstorage.ErrLoonTransient, "S3 503 SlowDown"),
			wantRetriable: true,
			wantErrTarget: merr.ErrServiceUnavailable,
		},
		{
			name:          "ErrStorage-wrapped ErrLoonTransient from V3 deltalog listing is retriable ErrServiceUnavailable",
			mockDelta:     true,
			injectedErr:   merr.WrapErrStorage(merr.Wrapf(objectstorage.ErrLoonTransient, "KMS throttle"), "get deltalogs"),
			wantRetriable: true,
			wantErrTarget: merr.ErrServiceUnavailable,
		},
		{
			name:          "bare ErrLoonPermanent from V3 record reader is non-retriable ErrDataIntegrity",
			mockDelta:     false,
			injectedErr:   merr.Wrapf(objectstorage.ErrLoonPermanent, "404 NoSuchKey"),
			wantRetriable: false,
			wantErrTarget: merr.ErrDataIntegrity,
		},
		{
			name:          "ErrStorage-wrapped ErrLoonPermanent from V3 deltalog listing preserves ErrStorage non-retriable",
			mockDelta:     true,
			injectedErr:   merr.WrapErrStorage(merr.Wrapf(objectstorage.ErrLoonPermanent, "403 AccessDenied"), "get deltalogs"),
			wantRetriable: false,
			wantErrTarget: merr.ErrStorage,
		},
	}

	for idx, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var patch *mockey.Mocker
			if tc.mockDelta {
				patch = mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return(nil, tc.injectedErr).Build()
			} else {
				patch = mockey.Mock(storage.NewManifestRecordReader).Return(nil, tc.injectedErr).Build()
			}
			defer patch.UnPatch()

			exec, err := New(context.Background(), Config{
				LocalRoot:       filepath.Join(t.TempDir(), "pk_index", "_unique"),
				TerminalTaskTTL: time.Minute,
			}, func(context.Context, *indexpb.StorageConfig) (Store, storage.ChunkManager, error) {
				return store, cm, nil
			})
			require.NoError(t, err)
			defer exec.Close()

			taskID := int64(700 + idx)
			req := &pkindexpb.PKScanSortRequest{
				TaskId: taskID, RunId: 1, JobId: 1, Mode: pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL,
				CollectionId: 501, Vchannel: "v0", Schema: schema, CutTimestamp: 500,
				StagingSstBasePath: filepath.Join(root, "staging"), OutputSstId: 960 + int64(idx), StorageConfig: cfg,
				Segments: []*pkindexpb.SegmentScanInput{{SegmentId: 6101, PartitionId: 10, ManifestPath: segManifest}},
			}
			require.NoError(t, exec.CreateScanSort(context.Background(), "c1", req, 8, taskcommon.Resource{}))
			state, _, res := waitScanSortTerminal(t, exec, "c1", taskID)
			require.Equal(t, taskcommon.Failed, state)
			require.Equal(t, tc.wantRetriable, res.GetRetriable())
			gotErr := merr.Error(res.GetStatus())
			require.ErrorIs(t, gotErr, tc.wantErrTarget)
			require.False(t, errors.Is(gotErr, merr.ErrServiceInternal), "must not collapse into ErrServiceInternal: %v", gotErr)
		})
	}
}
