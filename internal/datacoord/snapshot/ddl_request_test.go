package snapshot

import (
	"context"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/embed"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	datacatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/util/ddlrequest"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestDDLAtomicSnapshotWrites(t *testing.T) {
	paramtable.Init()
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	cfg.ListenClientUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.ListenPeerUrls = cfg.ListenClientUrls
	cfg.AdvertiseClientUrls = cfg.ListenClientUrls
	cfg.AdvertisePeerUrls = cfg.ListenPeerUrls
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	store, err := etcdkv.NewEmbededEtcdKV(cfg, "/meta")
	require.NoError(t, err)
	t.Cleanup(store.Close)
	ctx := t.Context()
	catalog := datacatalog.NewCatalog(store, "/meta")
	meta := &SnapshotMeta{
		catalog:         catalog,
		SnapshotID2Info: typeutil.NewConcurrentMap[UniqueID, *datapb.SnapshotInfo](),
		SnapshotName2ID: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[string, UniqueID]](),
	}
	names := typeutil.NewConcurrentMap[string, UniqueID]()
	meta.SnapshotName2ID.Insert(100, names)
	fresh := func(key, method string) *ddlrequest.Operation {
		return &ddlrequest.Operation{Identity: ddlrequest.Identity{
			Key: strings.Repeat(key, 64), Digest: strings.Repeat("f", 64),
		}, Method: method}
	}
	// Both storage formats must commit the pin and receipt in one transaction.
	for _, test := range []struct {
		id                     int64
		name, pinKey, unpinKey string
		mode                   datapb.SnapshotStorageMode
	}{
		{11, "payload", "a", "b", datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV},
		{12, "legacy", "c", "d", 0},
	} {
		snapshot := &datapb.SnapshotInfo{Id: test.id, Name: test.name, CollectionId: 100, StorageMode: test.mode}
		require.NoError(t, catalog.SaveSnapshot(ctx, snapshot))
		names.Insert(test.name, test.id)
		meta.SnapshotID2Info.Insert(test.id, snapshot)
		pinOp := fresh(test.pinKey, datapb.DataCoord_PinSnapshotData_FullMethodName)
		pin, count, err := meta.PinSnapshot(ddlrequest.Attach(ctx, pinOp), 100, test.name, 300)
		require.NoError(t, err)
		require.Equal(t, 1, count)
		require.True(t, pinOp.Saved)
		reply, err := fresh(test.pinKey, pinOp.Method).Load(ctx, store)
		require.NoError(t, err)
		require.Equal(t, pin, reply.(*datapb.PinSnapshotDataResponse).GetPinId())
		persisted, exists, err := catalog.LoadSnapshot(ctx, 100, test.id)
		require.NoError(t, err)
		require.True(t, exists)
		require.Equal(t, []int64{pin}, persisted.GetPinIds())
		// Drop the local publication to simulate a timeout during the
		// verification read, then reconcile from the same leader.
		meta.SnapshotID2Info.Insert(test.id, snapshot)
		meta.pinID2SnapshotID.Remove(pin)
		require.NoError(t, meta.ReconcilePins(ctx, test.id))
		require.True(t, meta.IsPinActive(pin))

		// Simulate a stale writer that missed the receipt. A failed guard
		// must not publish another pin, even to the in-process cache.
		if test.mode == datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage {
			// A stale multi-pin legacy record fails the catalog's byte
			// comparison before the transaction can check its receipt.
			old := cloneSnapshotInfo(persisted)
			old.PinIds = append(old.PinIds, pin+1)
			old.PinExpireAtMs[pin+1] = old.GetPinExpireAtMs()[pin]
			meta.SnapshotID2Info.Insert(test.id, old)
		}
		stale := fresh(test.pinKey, pinOp.Method)
		_, _, err = meta.PinSnapshot(ddlrequest.Attach(ctx, stale), 100, test.name, 300)
		require.Error(t, err)
		require.True(t, stale.Uncertain, "the winner's receipt requires a fresh lookup")
		current, _ := meta.SnapshotID2Info.Get(test.id)
		require.Equal(t, []int64{pin}, current.GetPinIds())
		persisted, _, err = catalog.LoadSnapshot(ctx, 100, test.id)
		require.NoError(t, err)
		require.Equal(t, []int64{pin}, persisted.GetPinIds())
		unpinOp := fresh(test.unpinKey, datapb.DataCoord_UnpinSnapshotData_FullMethodName)
		_, _, count, err = meta.UnpinSnapshot(ddlrequest.Attach(ctx, unpinOp), pin)
		require.NoError(t, err)
		require.Zero(t, count)
		require.True(t, unpinOp.Saved)
		persisted, _, err = catalog.LoadSnapshot(ctx, 100, test.id)
		require.NoError(t, err)
		require.Empty(t, persisted.GetPinIds())
	}

	// The restore callback uses the WAL job ID on every cluster. A retry
	// must not create a separate client reservation or a second pin.
	restore := fresh("0", datapb.DataCoord_RestoreSnapshot_FullMethodName)
	for range 2 {
		pin, count, err := meta.PinSnapshotWithID(ddlrequest.Attach(ctx, restore), 100, 12, "legacy", 0, 77)
		require.NoError(t, err)
		require.EqualValues(t, 77, pin)
		require.Equal(t, 1, count)
	}
	verify := fresh("0", restore.Method)
	result, err := verify.Load(ctx, store)
	require.NoError(t, err)
	require.Nil(t, result)
	require.Zero(t, verify.PinID)
	_, _, remaining, err := meta.UnpinSnapshot(ctx, 77)
	require.NoError(t, err)
	require.Zero(t, remaining)

	// The pin and receipt committed, but confirmation timed out. Reading
	// the matching snapshot must repair the cache without allowing the
	// caller to start a job using an unconfirmed reservation.
	unknown := fresh("f", datapb.DataCoord_ExportSnapshot_FullMethodName)
	func() {
		defer mockey.Mock((*ddlrequest.Write).Confirm).To(func(_ *ddlrequest.Write, c context.Context, _ kv.MetaKv, commitErr error) error {
			require.NoError(t, commitErr)
			ddlrequest.Current(c).Uncertain = true
			return context.DeadlineExceeded
		}).Build().UnPatch()
		id, _, err := meta.PinSnapshot(ddlrequest.Attach(ctx, unknown), 100, "legacy", 300)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Zero(t, id)
	}()
	confirmed := fresh("f", unknown.Method)
	pending, err := confirmed.Load(ctx, store)
	require.NoError(t, err)
	require.Nil(t, pending)
	require.Positive(t, confirmed.PinID)
	require.True(t, meta.IsPinActive(confirmed.PinID))
	original, active, err := meta.PinSnapshot(ddlrequest.Attach(ctx, confirmed), 100, "legacy", 300)
	require.NoError(t, err)
	require.Equal(t, confirmed.PinID, original)
	require.Equal(t, 1, active)

	// A coordinator can stop after the source pin and before the job.
	// Recovery may reuse that pin only on the same physical snapshot.
	op := fresh("e", datapb.DataCoord_ExportSnapshot_FullMethodName)
	pin, _, err := meta.PinSnapshot(ddlrequest.Attach(ctx, op), 100, "payload", 300)
	require.NoError(t, err)
	retry := fresh("e", op.Method)
	unfinished, err := retry.Load(ctx, store)
	require.NoError(t, err)
	require.Nil(t, unfinished)
	require.Equal(t, pin, retry.PinID)
	require.EqualValues(t, 11, retry.SnapshotID)
	resumed := ddlrequest.Attach(ctx, retry)
	_, _, err = meta.PinSnapshot(resumed, 100, "legacy", 300)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	deadline := time.Now().Add(time.Hour).UnixMilli()
	reused, count, err := meta.PinSnapshot(resumed, 100, "payload", 3600)
	require.NoError(t, err)
	require.Equal(t, pin, reused)
	require.Equal(t, 1, count)
	persisted, exists, err := catalog.LoadSnapshot(ctx, 100, 11)
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, []int64{pin}, persisted.GetPinIds())
	expiry := persisted.GetPinExpireAtMs()[pin]
	require.GreaterOrEqual(t, expiry, deadline)
	reused, count, err = meta.PinSnapshot(resumed, 100, "payload", 300)
	require.NoError(t, err)
	require.Equal(t, pin, reused)
	require.Equal(t, 1, count)
	actual, hasExpiry := meta.PinExpireAtMs(pin)
	require.True(t, hasExpiry)
	require.Equal(t, expiry, actual)
	export, err := NewSnapshotExportMeta(ctx, catalog)
	require.NoError(t, err)
	stale, err := NewSnapshotExportMeta(ctx, catalog)
	require.NoError(t, err)
	job := &snapshotExportJobView{record: &datapb.ExportSnapshotJob{JobId: 34, PinId: pin, CollectionId: 100, SnapshotName: "payload"}}
	final, err := ddlrequest.WithResult(resumed, &datapb.ExportSnapshotResponse{Status: merr.Success(), JobId: 34})
	require.NoError(t, err)
	require.NoError(t, export.CreateJob(final, job))
	require.True(t, retry.Saved)
	replay, err := fresh("e", op.Method).Load(ctx, store)
	require.NoError(t, err)
	require.EqualValues(t, 34, replay.(*datapb.ExportSnapshotResponse).GetJobId())
	manager := NewSnapshotExportManager(ctx, stale, nil, nil, nil)
	defer manager.Close()
	require.NoError(t, manager.ReconcileJob(ctx, 34))
	require.Len(t, manager.wakeCh, 1)
	<-manager.wakeCh
	require.NoError(t, manager.ReconcileJob(ctx, 34))
	require.NoError(t, manager.ReconcileJob(ctx, 35))
	require.Empty(t, manager.wakeCh)
	require.Len(t, stale.GetJobs(), 1)
	require.NoError(t, meta.ReconcilePins(ctx, 999))
	recovered, err := NewSnapshotExportMeta(ctx, catalog)
	require.NoError(t, err)
	job, ok := recovered.GetJob(34)
	require.True(t, ok)
	require.Equal(t, pin, job.record.GetPinId())
	require.Len(t, recovered.GetJobs(), 1)
}
