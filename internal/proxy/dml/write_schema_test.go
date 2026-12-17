package dml

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestResolveWriteSchema(t *testing.T) {
	write := &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{Name: "canonical", Version: 2}}
	old := &collectionInfo{UpdateTimestamp: 10}
	fresh := &collectionInfo{UpdateTimestamp: 20, Schema: write}
	// A second DDL can advance the timestamp before the versions agree.
	intermediate := &collectionInfo{UpdateTimestamp: 15, Schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{Version: 1}}}
	for _, tc := range []struct {
		name      string
		timestamp uint64
		lookups   []*collectionInfo // repeat the last entry while publication is stalled
		wantErr   error
		evictions int
	}{
		{"no SDK timestamp", 0, []*collectionInfo{old}, nil, 0},
		{"published match", 20, []*collectionInfo{fresh}, nil, 0},
		{"published mismatch", 10, []*collectionInfo{fresh}, merr.ErrCollectionSchemaMismatch, 0},
		{"immediate refresh", 20, []*collectionInfo{old, fresh}, nil, 1},
		{"push after first eviction", 10, []*collectionInfo{old, old, fresh}, merr.ErrCollectionSchemaMismatch, 1},
		{"push missed", 20, []*collectionInfo{old, old, old, fresh}, nil, 2},
		{"stalled publication", 10, []*collectionInfo{old}, merr.ErrCollectionSchemaVersionNotReady, -1},
		{"continuous DDL", 10, []*collectionInfo{old, intermediate}, merr.ErrCollectionSchemaMismatch, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var evictions []time.Duration
				var reads int
				defer mockey.Mock((*metacache.MetaCache).GetCollectionInfo).To(func(*metacache.MetaCache, context.Context, string, string, int64) (*collectionInfo, error) {
					info := tc.lookups[min(reads, len(tc.lookups)-1)]
					reads++
					return info, nil
				}).Build().UnPatch()
				defer mockey.Mock((*collectionInfo).GetWriteSchema).Return(write, nil).Build().UnPatch()
				defer mockey.Mock((*metacache.MetaCache).RemoveCollectionsByID).To(func(_ *metacache.MetaCache, _ context.Context, id int64) []string {
					require.EqualValues(t, 42, id)
					evictions = append(evictions, time.Since(start))
					return nil
				}).Build().UnPatch()
				info, got, err := resolveWriteSchema(t.Context(), &metacache.MetaCache{}, "db", "alias", 42, tc.timestamp)
				require.ErrorIs(t, err, tc.wantErr)
				if err == nil {
					require.Same(t, write, got)
					require.Same(t, tc.lookups[len(tc.lookups)-1], info)
				} else {
					require.ErrorContains(t, err, "canonical")
				}
				if tc.evictions < 0 {
					require.Equal(t, writeSchemaPublishWaitTimeout, time.Since(start))
					require.GreaterOrEqual(t, len(evictions), 6)
					require.Equal(t, []time.Duration{0, 10 * time.Millisecond, 30 * time.Millisecond, 70 * time.Millisecond, 150 * time.Millisecond, 250 * time.Millisecond}, evictions[:6])
					require.Equal(t, tc.wantErr == merr.ErrCollectionSchemaVersionNotReady, merr.Status(err).GetRetriable())
				} else {
					require.Len(t, evictions, tc.evictions)
					if tc.evictions > 0 {
						require.Zero(t, evictions[0])
					}
				}
			})
		})
	}
}

func TestResolveWriteSchemaAtPublishDeadline(t *testing.T) {
	for _, tc := range []struct {
		name       string
		refreshErr error
		wantErr    error
	}{
		{"both snapshots refreshed", nil, nil},
		{"only published snapshot refreshed", context.DeadlineExceeded, merr.ErrCollectionSchemaVersionNotReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				initialWrite := &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{Name: "c", Version: 2}}
				refreshedWrite := &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{Name: "c", Version: 2}}
				stale := &collectionInfo{UpdateTimestamp: 10, Schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{Version: 1}}}
				published := &collectionInfo{UpdateTimestamp: 20, Schema: refreshedWrite}
				defer mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(mockey.Sequence(stale, nil).Then(published, nil)).Build().UnPatch()
				defer mockey.Mock((*metacache.MetaCache).RemoveCollectionsByID).Return(nil).Build().UnPatch()
				defer mockey.Mock((*collectionInfo).GetWriteSchema).To(func(info *collectionInfo, ctx context.Context) (*schemaInfo, error) {
					if info == stale {
						return initialWrite, nil
					}
					<-ctx.Done()
					if tc.refreshErr != nil {
						return nil, tc.refreshErr
					}
					return refreshedWrite, nil
				}).Build().UnPatch()
				info, write, err := resolveWriteSchema(t.Context(), &metacache.MetaCache{}, "db", "c", 42, 20)
				require.ErrorIs(t, err, tc.wantErr)
				if tc.wantErr == nil {
					require.Same(t, published, info)
					require.Same(t, refreshedWrite, write)
				} else {
					require.Nil(t, info)
					require.Nil(t, write)
				}
			})
		})
	}
}

func TestResolveWriteSchemaRefreshErrors(t *testing.T) {
	for _, tc := range []struct {
		name                string
		failInfo, failWrite int
		wantErr             error
	}{
		{"initial info", 1, 0, merr.ErrCollectionNotFound},
		{"initial write", 0, 1, merr.ErrServiceUnavailable},
		{"evicted info", 2, 0, merr.ErrCollectionNotFound},
		{"probe info", 3, 0, merr.ErrCollectionNotFound},
		{"refreshed write", 0, 2, merr.ErrServiceUnavailable},
		{"cancel during refresh", 2, 0, context.Canceled},
		{"client deadline", 2, 0, context.DeadlineExceeded},
		{"cancel while eviction drains fills", 0, 0, context.Canceled},
		{"budget expires during refresh", 2, 0, merr.ErrCollectionSchemaVersionNotReady},
		{"advanced probe then timeout", 4, 0, merr.ErrCollectionSchemaMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.wantErr == context.DeadlineExceeded {
					var stop context.CancelFunc
					ctx, stop = context.WithTimeout(ctx, time.Millisecond)
					defer stop()
				}
				var reads, writes int
				defer mockey.Mock((*metacache.MetaCache).GetCollectionInfo).To(func(_ *metacache.MetaCache, lookupCtx context.Context, _, _ string, _ int64) (*collectionInfo, error) {
					reads++
					if reads == tc.failInfo {
						switch tc.wantErr {
						case context.Canceled:
							cancel()
							return nil, context.Canceled
						case context.DeadlineExceeded, merr.ErrCollectionSchemaVersionNotReady, merr.ErrCollectionSchemaMismatch:
							<-lookupCtx.Done()
							return nil, lookupCtx.Err()
						default:
							return nil, tc.wantErr
						}
					}
					if reads == 3 {
						return &collectionInfo{UpdateTimestamp: 20}, nil
					}
					return &collectionInfo{UpdateTimestamp: 10}, nil
				}).Build().UnPatch()
				defer mockey.Mock((*collectionInfo).GetWriteSchema).To(func(*metacache.CollectionInfo, context.Context) (*schemaInfo, error) {
					writes++
					if writes == tc.failWrite {
						return nil, tc.wantErr
					}
					return &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{Version: 2}}, nil
				}).Build().UnPatch()
				defer mockey.Mock((*metacache.MetaCache).RemoveCollectionsByID).To(func(*metacache.MetaCache, context.Context, int64) []string {
					if tc.failInfo == 0 && tc.wantErr == context.Canceled {
						cancel()
					}
					return nil
				}).Build().UnPatch()
				_, _, err := resolveWriteSchema(ctx, &metacache.MetaCache{}, "db", "alias", 42, 10)
				require.ErrorIs(t, err, tc.wantErr)
				if tc.failInfo == 0 && tc.wantErr == context.Canceled {
					require.Equal(t, 1, reads)
				}
			})
		})
	}
}

func TestInsertUpsertWriteSchemaPublication(t *testing.T) {
	cache := &metacache.MetaCache{}
	write := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "canonical", DbName: "write_db", Version: 2,
		Fields:     []*schemapb.FieldSchema{{Name: "pk", FieldID: 101, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
		Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "1"}},
	})
	stale := &collectionInfo{
		Schema: mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name: "published", Version: 1,
			Fields: []*schemapb.FieldSchema{write.Fields[0], {Name: "emb_start", FieldID: 102, DataType: schemapb.DataType_Int64, Nullable: true}},
		}),
		DBName: "published_db", UpdateTimestamp: 10,
	}
	fresh := &collectionInfo{Schema: write, UpdateTimestamp: 20}
	current := stale
	defer mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(int64(42), nil).Build().UnPatch()
	defer mockey.Mock((*metacache.MetaCache).GetCollectionInfo).To(func(*metacache.MetaCache, context.Context, string, string, int64) (*collectionInfo, error) {
		return current, nil
	}).Build().UnPatch()
	defer mockey.Mock((*collectionInfo).GetWriteSchema).Return(write, nil).Build().UnPatch()
	defer mockey.Mock((*metacache.MetaCache).RemoveCollectionsByID).To(func(*metacache.MetaCache, context.Context, int64) []string {
		current = fresh
		return nil
	}).Build().UnPatch()

	pk := int64FieldData("pk", 101, []int64{1})
	dropped := int64FieldData("emb_start", 102, nil)
	dropped.ValidData = []bool{false}
	fields := []*schemapb.FieldData{pk, dropped}
	insert := &InsertTask{
		baseTask: baseTask{MetaCache: cache}, schemaTimestamp: 10,
		insertMsg: &BaseInsertTask{InsertRequest: &msgpb.InsertRequest{
			CollectionName: "alias", DbName: "request_db", FieldsData: fields, NumRows: 1,
		}},
	}
	require.ErrorIs(t, insert.PreExecute(t.Context()), merr.ErrCollectionSchemaMismatch)
	current = stale
	upsert := &UpsertTask{
		baseTask: baseTask{MetaCache: cache}, schemaTimestamp: 10, idAllocator: &allocator.IDAllocator{},
		req: &milvuspb.UpsertRequest{
			CollectionName: "alias", DbName: "request_db", FieldsData: fields, NumRows: 1,
		},
	}
	require.ErrorIs(t, upsert.PreExecute(t.Context()), merr.ErrCollectionSchemaMismatch)

	current = stale
	insert.schemaTimestamp = 0
	insert.idempotencyKey = "key"
	defer mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(true).Build().UnPatch()
	require.ErrorContains(t, insert.PreExecute(t.Context()), "encrypted collection")
	require.Equal(t, "canonical", insert.insertMsg.CollectionName)
	require.Equal(t, "write_db", insert.insertMsg.DbName)

	upsert.schemaTimestamp = 20
	upsert.req.FieldsData = []*schemapb.FieldData{pk}
	defer mockey.Mock((*allocator.IDAllocator).Alloc).Return(int64(10), int64(11), nil).Build().UnPatch()
	defer mockey.Mock((*metacache.MetaCache).GetPartitionID).Return(int64(7), nil).Build().UnPatch()
	defer mockey.Mock((*metacache.MetaCache).GetPartitionInfo).To(func(_ *metacache.MetaCache, _ context.Context, db, col, partition string) (*partitionInfo, error) {
		require.Equal(t, "write_db", db)
		require.Equal(t, "canonical", col)
		require.Empty(t, partition)
		return &partitionInfo{Name: "p"}, nil
	}).Build().UnPatch()
	require.NoError(t, upsert.PreExecute(t.Context()))
	require.EqualValues(t, 1, upsert.result.UpsertCnt)
	require.Equal(t, "canonical", upsert.upsertMsg.InsertMsg.CollectionName)
	require.Equal(t, "write_db", upsert.upsertMsg.DeleteMsg.DbName)
}

// Timestamp-less SDK requests must still validate their payload against the SN schema.
func TestInsertWriteSchemaValidation(t *testing.T) {
	cache := &metacache.MetaCache{}
	info := &collectionInfo{DBName: "published_db"}
	defer mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(info, nil).Build().UnPatch()
	defer mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(int64(42), nil).Build().UnPatch()
	defer mockey.Mock((*allocator.IDAllocator).Alloc).Return(int64(10), int64(12), nil).Build().UnPatch()
	for _, tc := range []struct {
		name    string
		change  func(*InsertTask, *schemapb.CollectionSchema)
		message string
	}{
		{"invalid request name", func(task *InsertTask, _ *schemapb.CollectionSchema) { task.insertMsg.CollectionName = "" }, "collection name"},
		{"no primary field", func(_ *InsertTask, s *schemapb.CollectionSchema) { s.Fields[0].IsPrimaryKey = false }, "primary field is not found"},
		{"dropped column", func(task *InsertTask, _ *schemapb.CollectionSchema) {
			task.insertMsg.FieldsData[1].FieldName = "emb_start"
		}, "emb_start"},
		{"missing primary key", func(task *InsertTask, _ *schemapb.CollectionSchema) {
			task.insertMsg.FieldsData = task.insertMsg.FieldsData[1:]
		}, "pk"},
		{"missing nullable column", func(task *InsertTask, s *schemapb.CollectionSchema) {
			s.Fields[1].Nullable = true
			task.insertMsg.FieldsData = task.insertMsg.FieldsData[:1]
		}, ""},
		{"invalid UTF8", func(task *InsertTask, s *schemapb.CollectionSchema) {
			s.Fields[1].DataType = schemapb.DataType_VarChar
			task.insertMsg.FieldsData[1] = stringFieldData(102, "value", []string{string([]byte{0xff}), "ok"})
		}, "utf-8"},
		{"invalid partition", func(task *InsertTask, _ *schemapb.CollectionSchema) { task.insertMsg.PartitionName = "!" }, "partition name"},
		{"invalid dynamic field", func(task *InsertTask, s *schemapb.CollectionSchema) {
			s.EnableDynamicField = true
			dynamic := jsonPathTestField("bad json")
			dynamic.IsDynamic = true
			task.insertMsg.FieldsData = append(task.insertMsg.FieldsData, dynamic)
		}, "invalid dynamic field"},
		{"old scalar for array column", func(_ *InsertTask, s *schemapb.CollectionSchema) {
			s.Fields[1].DataType = schemapb.DataType_Array
			s.Fields[1].ElementType = schemapb.DataType_Int64
		}, "FieldData_Scalars"},
		{"short column", func(task *InsertTask, _ *schemapb.CollectionSchema) {
			task.insertMsg.FieldsData[1] = int64FieldData("value", 102, []int64{1})
		}, "row"},
		{"default partition lookup", func(task *InsertTask, _ *schemapb.CollectionSchema) { task.insertMsg.PartitionName = "" }, "partition not found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := newInsertTaskForIdempotencyTest(cache, &allocator.IDAllocator{}, "")
			s := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{Name: "pk", FieldID: 101, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{Name: "value", FieldID: 102, DataType: schemapb.DataType_Int64},
			}}
			tc.change(&task, s)
			defer mockey.Mock((*collectionInfo).GetWriteSchema).Return(mustNewSchemaInfo(s), nil).Build().UnPatch()
			defer mockey.Mock((*metacache.MetaCache).GetPartitionInfo).To(func(_ *metacache.MetaCache, _ context.Context, db, col, partition string) (*partitionInfo, error) {
				require.Equal(t, "published_db", db)
				require.Equal(t, "coll", col)
				require.Empty(t, partition)
				return nil, merr.ErrPartitionNotFound
			}).Build().UnPatch()
			err := task.PreExecute(t.Context())
			if tc.message == "" {
				require.NoError(t, err)
				require.Len(t, task.insertMsg.FieldsData, 2)
				require.Equal(t, []bool{false, false}, task.insertMsg.FieldsData[1].GetValidData())
			} else {
				require.ErrorContains(t, err, tc.message)
			}
		})
	}
}
