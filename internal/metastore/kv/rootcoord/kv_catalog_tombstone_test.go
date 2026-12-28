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
	"github.com/milvus-io/milvus/internal/kv/mocks"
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
	defaultKey := BuildCollectionKeyWithDBID(util.DefaultDBID, 99999)
	kv.EXPECT().Load(mock.Anything, defaultKey).Return(tombstone(), nil).Once()

	kc := NewCatalog(kv)
	got, err := kc.GetCollectionByID(ctx, util.DefaultDBID, 1, 99999)
	assert.Error(t, err)
	assert.True(t, merr.ErrCollectionNotFound.Is(err))
	assert.Nil(t, got)
}

func TestCatalog_GetCollectionByID_DefaultLoadErrorIsPreserved(t *testing.T) {
	ctx := context.Background()
	defaultKey := BuildCollectionKeyWithDBID(util.DefaultDBID, 42)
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
	defaultKey := BuildCollectionKeyWithDBID(util.DefaultDBID, 42)
	for _, loadErr := range []error{context.DeadlineExceeded, context.Canceled} {
		kv := mocks.NewTxnKV(t)
		// The KV layer returns the context error unwrapped. It must reach the
		// caller unchanged.
		kv.EXPECT().Load(mock.Anything, defaultKey).Return("", loadErr).Once()

		kc := NewCatalog(kv)
		got, err := kc.GetCollectionByID(ctx, util.DefaultDBID, 1, 42)
		assert.ErrorIs(t, err, loadErr)
		assert.True(t, merr.IsCanceledOrTimeout(err))
		assert.False(t, merr.ErrCollectionNotFound.Is(err))
		assert.Nil(t, got)
	}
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

	kv.EXPECT().LoadWithPrefix(mock.Anything, BuildDatabasePrefixWithDBID(testDb)).
		Return([]string{"k-tomb", "k-ok"}, []string{tombstone(), string(bColl)}, nil).Once()

	// The collection was dropped after the prefix scan.
	kv.EXPECT().Load(mock.Anything, BuildCollectionKeyWithDBID(testDb, 7)).Return(tombstone(), nil).Once()
	kc := NewCatalog(kv)
	got, err := kc.GetCollectionByName(ctx, testDb, "db", "target", 1)
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	assert.Nil(t, got)
}

func TestCatalog_listPartitions_SkipsTombstone(t *testing.T) {
	ctx := context.Background()
	part := &pb.PartitionInfo{PartitionID: 1, CollectionId: 1}
	b, err := proto.Marshal(part)
	require.NoError(t, err)

	kv := mocks.NewTxnKV(t)
	kv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).
		Return([]string{"k-tomb", "k-ok"}, []string{tombstone(), string(b)}, nil)

	kc := NewCatalog(kv).(*Catalog)
	got, err := kc.listPartitions(ctx, 1, 0)
	assert.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, int64(1), got[0].PartitionID)
}

func TestCatalog_listFields_SkipsTombstone(t *testing.T) {
	ctx := context.Background()
	field := &schemapb.FieldSchema{FieldID: 100, Name: "f"}
	b, err := proto.Marshal(field)
	require.NoError(t, err)

	kv := mocks.NewTxnKV(t)
	kv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).
		Return([]string{"k-tomb", "k-ok"}, []string{tombstone(), string(b)}, nil)

	kc := NewCatalog(kv).(*Catalog)
	got, err := kc.listFields(ctx, 1, 0)
	assert.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, int64(100), got[0].FieldID)
}

func TestCatalog_listStructArrayFields_SkipsTombstone(t *testing.T) {
	ctx := context.Background()
	sf := &schemapb.StructArrayFieldSchema{FieldID: 200, Name: "s"}
	b, err := proto.Marshal(sf)
	require.NoError(t, err)

	kv := mocks.NewTxnKV(t)
	kv.EXPECT().LoadWithPrefix(mock.Anything, mock.Anything).
		Return([]string{"k-tomb", "k-ok"}, []string{tombstone(), string(b)}, nil)

	kc := NewCatalog(kv).(*Catalog)
	got, err := kc.listStructArrayFields(ctx, 1, 0)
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
