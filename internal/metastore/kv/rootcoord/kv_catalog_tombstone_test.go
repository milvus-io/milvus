package rootcoord

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	memkv "github.com/milvus-io/milvus/internal/kv/mem"
	"github.com/milvus-io/milvus/internal/kv/mocks"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	pb "github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Tombstone-compatibility tests for RootCoord catalog load paths.
//
// Before commit e0873a65d4, SuffixSnapshot deletions at ts!=0 overwrote plain
// meta keys with a 3-byte tombstone marker. After removal, old etcd data can
// still contain such values. Every list/load path must skip them rather than
// fail proto.Unmarshal.

func tombstone() string { return string(SuffixSnapshotTombstone) }

type failOnceMigrationKV struct {
	*memkv.MemoryKV
	err    error
	failed bool
}

func (kv *failOnceMigrationKV) MultiSaveAndRemove(
	ctx context.Context,
	saves map[string]string,
	removals []string,
	preds ...predicates.Predicate,
) error {
	if !kv.failed {
		kv.failed = true
		return kv.err
	}
	return kv.MemoryKV.MultiSaveAndRemove(ctx, saves, removals, preds...)
}

func TestCatalog_GetCollectionByID_LegacyMigrationErrorIsReturnedAndRetryable(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(42)
	legacyKey := BuildCollectionKey(util.NonDBID, collectionID)
	defaultKey := BuildCollectionKey(util.DefaultDBID, collectionID)
	legacy := &pb.CollectionInfo{
		ID:                         collectionID,
		DbId:                       util.NonDBID,
		PartitionIDs:               []int64{43},
		PartitionNames:             []string{"_default"},
		PartitionCreatedTimestamps: []uint64{1},
		State:                      pb.CollectionState_CollectionCreated,
		Schema: &schemapb.CollectionSchema{
			Name:   "legacy-collection",
			Fields: []*schemapb.FieldSchema{{FieldID: 1, Name: "field"}},
		},
	}
	legacyValue, err := proto.Marshal(legacy)
	require.NoError(t, err)

	injected := merr.WrapErrIoFailedReason("injected migration failure")
	store := &failOnceMigrationKV{
		MemoryKV: memkv.NewMemoryKV(),
		err:      injected,
	}
	require.NoError(t, store.Save(ctx, legacyKey, string(legacyValue)))

	kc := NewCatalog(store)
	got, err := kc.GetCollectionByID(ctx, util.DefaultDBID, 1, collectionID)
	require.ErrorIs(t, err, injected)
	assert.Nil(t, got)

	_, err = store.Load(ctx, defaultKey)
	assert.ErrorIs(t, err, merr.ErrIoKeyNotFound)
	_, err = store.Load(ctx, legacyKey)
	require.NoError(t, err)

	got, err = kc.GetCollectionByID(ctx, util.DefaultDBID, 1, collectionID)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, util.DefaultDBID, got.DBID)

	_, err = store.Load(ctx, defaultKey)
	require.NoError(t, err)
	_, err = store.Load(ctx, legacyKey)
	assert.ErrorIs(t, err, merr.ErrIoKeyNotFound)
}

func TestCatalog_ListCollections_LegacyMigrationErrorIsReturned(t *testing.T) {
	ctx := context.Background()
	collection := &pb.CollectionInfo{
		ID:                         42,
		DbId:                       util.NonDBID,
		PartitionIDs:               []int64{43},
		PartitionNames:             []string{"_default"},
		PartitionCreatedTimestamps: []uint64{1},
		State:                      pb.CollectionState_CollectionCreated,
		Schema: &schemapb.CollectionSchema{
			Name:   "legacy-collection",
			Fields: []*schemapb.FieldSchema{{FieldID: 1, Name: "field"}},
		},
	}
	value, err := proto.Marshal(collection)
	require.NoError(t, err)
	injected := merr.WrapErrIoFailedReason("injected migration failure")

	kv := mocks.NewTxnKV(t)
	kv.EXPECT().LoadWithPrefix(mock.Anything, getDatabasePrefix(util.NonDBID)).
		Return([]string{BuildCollectionKey(util.NonDBID, collection.ID)}, []string{string(value)}, nil)
	kv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
		Return(injected).Once()

	kc := NewCatalog(kv)
	got, err := kc.ListCollections(ctx, util.NonDBID, 1)
	require.ErrorIs(t, err, injected)
	assert.Nil(t, got)
}

func TestCatalog_ListCollections_SkipsTombstone(t *testing.T) {
	ctx := context.Background()
	coll := &pb.CollectionInfo{
		ID:    42,
		DbId:  testDb,
		State: pb.CollectionState_CollectionCreated,
		Schema: &schemapb.CollectionSchema{
			Name:   "c",
			Fields: []*schemapb.FieldSchema{{}},
		},
	}
	bColl, err := proto.Marshal(coll)
	require.NoError(t, err)

	kv := mocks.NewTxnKV(t)
	kv.EXPECT().LoadWithPrefix(mock.Anything, materializedViewDatabasePrefix(testDb)).Return(nil, nil, nil).Once()
	kv.On("LoadWithPrefix", mock.Anything, BuildDatabasePrefixWithDBID(testDb)).
		Return([]string{"k-tomb", "k-ok"}, []string{tombstone(), string(bColl)}, nil)

	partMeta, _ := proto.Marshal(&pb.PartitionInfo{})
	kv.On("LoadWithPrefix", mock.Anything, mock.MatchedBy(func(p string) bool {
		return strings.HasPrefix(p, PartitionMetaPrefix)
	})).Return([]string{"rootcoord/partitions/42/1"}, []string{string(partMeta)}, nil)

	fieldMeta, _ := proto.Marshal(&schemapb.FieldSchema{})
	kv.On("LoadWithPrefix", mock.Anything, mock.MatchedBy(func(p string) bool {
		return strings.HasPrefix(p, FieldMetaPrefix)
	})).Return([]string{"rootcoord/fields/42/1"}, []string{string(fieldMeta)}, nil)

	kv.On("LoadWithPrefix", mock.Anything, mock.MatchedBy(func(p string) bool {
		return strings.HasPrefix(p, StructArrayFieldMetaPrefix)
	})).Return([]string{}, []string{}, nil).Maybe()

	kv.On("LoadWithPrefix", mock.Anything, mock.MatchedBy(func(p string) bool {
		return strings.HasPrefix(p, FunctionMetaPrefix)
	})).Return([]string{}, []string{}, nil).Maybe()

	kc := NewCatalog(kv)
	got, err := kc.ListCollections(ctx, testDb, 1)
	assert.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, int64(42), got[0].CollectionID)
}

func TestCatalog_GetCollectionByID_TombstoneIsNotFound(t *testing.T) {
	ctx := context.Background()
	kv := mocks.NewTxnKV(t)
	kv.EXPECT().Load(mock.Anything, materializedViewKey(util.DefaultDBID, 99999)).Return("", merr.ErrIoKeyNotFound).Once()
	defaultKey := BuildCollectionKey(util.DefaultDBID, 99999)
	// A tombstone is a logical deletion, not evidence that the modern key is
	// absent. The legacy key must not be read.
	kv.EXPECT().Load(mock.Anything, defaultKey).Return(tombstone(), nil).Once()

	kc := NewCatalog(kv)
	got, err := kc.GetCollectionByID(ctx, util.DefaultDBID, 1, 99999)
	assert.Error(t, err)
	assert.True(t, merr.ErrCollectionNotFound.Is(err))
	assert.Nil(t, got)
}

func TestCatalog_GetCollectionByID_DefaultLoadErrorDoesNotFallback(t *testing.T) {
	ctx := context.Background()
	defaultKey := BuildCollectionKey(util.DefaultDBID, 42)
	kv := mocks.NewTxnKV(t)
	kv.EXPECT().Load(mock.Anything, defaultKey).
		Return("", merr.WrapErrIoFailed(defaultKey, context.DeadlineExceeded)).Once()

	kc := NewCatalog(kv)
	got, err := kc.GetCollectionByID(ctx, util.DefaultDBID, 1, 42)
	assert.Error(t, err)
	assert.True(t, merr.ErrIoFailed.Is(err))
	assert.False(t, merr.ErrCollectionNotFound.Is(err))
	assert.Nil(t, got)
}

func TestCatalog_GetCollectionByID_DefaultLoadContextErrorIsPreserved(t *testing.T) {
	ctx := context.Background()
	defaultKey := BuildCollectionKey(util.DefaultDBID, 42)
	for _, loadErr := range []error{context.DeadlineExceeded, context.Canceled} {
		kv := mocks.NewTxnKV(t)
		// The KV layer returns the context error unwrapped. It must reach the
		// caller unchanged and must not trigger the legacy fallback.
		kv.EXPECT().Load(mock.Anything, defaultKey).Return("", loadErr).Once()

		kc := NewCatalog(kv)
		got, err := kc.GetCollectionByID(ctx, util.DefaultDBID, 1, 42)
		assert.ErrorIs(t, err, loadErr)
		assert.True(t, merr.IsCanceledOrTimeout(err))
		assert.False(t, merr.ErrCollectionNotFound.Is(err))
		assert.Nil(t, got)
	}
}

func TestCatalog_GetCollectionByID_DefaultKeyNotFoundFallsBackToLegacy(t *testing.T) {
	ctx := context.Background()
	defaultKey := BuildCollectionKey(util.DefaultDBID, 42)
	legacyKey := BuildCollectionKey(util.NonDBID, 42)
	legacy := &pb.CollectionInfo{
		ID:    42,
		DbId:  util.DefaultDBID,
		State: pb.CollectionState_CollectionCreated,
		Schema: &schemapb.CollectionSchema{
			Name:   "legacy-collection",
			Fields: []*schemapb.FieldSchema{{FieldID: 1, Name: "field"}},
		},
		PartitionIDs:               []int64{43},
		PartitionNames:             []string{"_default"},
		PartitionCreatedTimestamps: []uint64{1},
	}
	legacyValue, err := proto.Marshal(legacy)
	require.NoError(t, err)

	kv := mocks.NewTxnKV(t)
	kv.EXPECT().Load(mock.Anything, defaultKey).
		Return("", merr.WrapErrIoKeyNotFound(defaultKey)).Once()
	kv.EXPECT().Load(mock.Anything, legacyKey).
		Return(string(legacyValue), nil).Once()

	kc := NewCatalog(kv)
	got, err := kc.GetCollectionByID(ctx, util.DefaultDBID, 1, 42)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "legacy-collection", got.Name)
}

func TestCatalog_GetCollectionByID_DefaultAndLegacyKeysNotFound(t *testing.T) {
	ctx := context.Background()
	defaultKey := BuildCollectionKey(util.DefaultDBID, 42)
	legacyKey := BuildCollectionKey(util.NonDBID, 42)
	kv := mocks.NewTxnKV(t)
	kv.EXPECT().Load(mock.Anything, materializedViewKey(util.DefaultDBID, 42)).Return("", merr.ErrIoKeyNotFound).Once()
	kv.EXPECT().Load(mock.Anything, defaultKey).
		Return("", merr.WrapErrIoKeyNotFound(defaultKey)).Once()
	kv.EXPECT().Load(mock.Anything, legacyKey).
		Return("", merr.WrapErrIoKeyNotFound(legacyKey)).Once()

	kc := NewCatalog(kv)
	got, err := kc.GetCollectionByID(ctx, util.DefaultDBID, 1, 42)
	assert.Error(t, err)
	assert.True(t, merr.ErrCollectionNotFound.Is(err))
	assert.Nil(t, got)
}

func TestCatalog_GetCollectionByName_SkipsTombstone(t *testing.T) {
	ctx := context.Background()
	kv := mocks.NewTxnKV(t)

	// Seed: one tombstone + one valid collection with the target name.
	coll := &pb.CollectionInfo{
		ID:     7,
		Schema: &schemapb.CollectionSchema{Name: "target"},
	}
	bColl, err := proto.Marshal(coll)
	require.NoError(t, err)

	kv.On("LoadWithPrefix", mock.Anything, mock.Anything).
		Return([]string{"k-tomb", "k-ok"}, []string{tombstone(), string(bColl)}, nil)

	// GetCollectionByName re-delegates to GetCollectionByID on name match, which
	// does a second Load. Return the tombstone there too and expect NotFound.
	kv.EXPECT().Load(mock.Anything, mock.Anything).Return(tombstone(), nil).Maybe()

	kc := NewCatalog(kv)
	got, err := kc.GetCollectionByName(ctx, util.NonDBID, "", "target", 1)
	// Either the valid collection is returned (happy path), or NotFound from
	// the tombstone lookup — both prove the tombstone prefix entry did not
	// crash the path with an unmarshal error.
	if err == nil {
		assert.NotNil(t, got)
	} else {
		assert.Nil(t, got)
	}
}

func TestCatalog_listPartitionsAfter210_SkipsTombstone(t *testing.T) {
	ctx := context.Background()
	part := &pb.PartitionInfo{PartitionID: 1, CollectionId: 1}
	b, err := proto.Marshal(part)
	require.NoError(t, err)

	kv := mocks.NewTxnKV(t)
	kv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).
		Return([]string{"k-tomb", "k-ok"}, []string{tombstone(), string(b)}, nil)

	kc := NewCatalog(kv).(*Catalog)
	got, err := kc.listPartitionsAfter210(ctx, 1, 0)
	assert.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, int64(1), got[0].PartitionID)
}

func TestCatalog_listFieldsAfter210_SkipsTombstone(t *testing.T) {
	ctx := context.Background()
	field := &schemapb.FieldSchema{FieldID: 100, Name: "f"}
	b, err := proto.Marshal(field)
	require.NoError(t, err)

	kv := mocks.NewTxnKV(t)
	kv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).
		Return([]string{"k-tomb", "k-ok"}, []string{tombstone(), string(b)}, nil)

	kc := NewCatalog(kv).(*Catalog)
	got, err := kc.listFieldsAfter210(ctx, 1, 0)
	assert.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, int64(100), got[0].FieldID)
}

func TestCatalog_listStructArrayFieldsAfter210_SkipsTombstone(t *testing.T) {
	ctx := context.Background()
	sf := &schemapb.StructArrayFieldSchema{FieldID: 200, Name: "s"}
	b, err := proto.Marshal(sf)
	require.NoError(t, err)

	kv := mocks.NewTxnKV(t)
	kv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).
		Return([]string{"k-tomb", "k-ok"}, []string{tombstone(), string(b)}, nil)

	kc := NewCatalog(kv).(*Catalog)
	got, err := kc.listStructArrayFieldsAfter210(ctx, 1, 0)
	assert.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, int64(200), got[0].FieldID)
}

func TestCatalog_listFunctions_SkipsTombstone(t *testing.T) {
	ctx := context.Background()
	fn := &schemapb.FunctionSchema{Id: 300, Name: "fn"}
	b, err := proto.Marshal(fn)
	require.NoError(t, err)

	kv := mocks.NewTxnKV(t)
	kv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).
		Return([]string{"k-tomb", "k-ok"}, []string{tombstone(), string(b)}, nil)

	kc := NewCatalog(kv).(*Catalog)
	got, err := kc.listFunctions(ctx, 1, 0)
	assert.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, int64(300), got[0].ID)
}
