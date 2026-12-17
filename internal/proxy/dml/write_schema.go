package dml

import (
	"cmp"
	"context"
	"time"

	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const writeSchemaPublishWaitTimeout = 2 * time.Second

func publishedVersion(info *metacache.CollectionInfo) int32 {
	if info.Schema == nil {
		return 0
	}
	return info.Schema.GetVersion()
}

func resolveWriteSchema(ctx context.Context, cache metacache.Cache, dbName, name string, id int64, timestamp uint64) (*metacache.CollectionInfo, *metacache.SchemaInfo, error) {
	info, err := cache.GetCollectionInfo(ctx, dbName, name, id)
	if err != nil {
		return nil, nil, err
	}
	write, err := info.GetWriteSchema(ctx)
	if err != nil {
		return nil, nil, err
	}
	if timestamp == 0 {
		return info, write, nil
	}

	if publishedVersion(info) != write.GetVersion() {
		// The budget covers refresh RPCs and backoff. MetaCache synchronously
		// drains existing fills during eviction, which can outlast the budget.
		waitCtx, cancel := context.WithTimeout(ctx, writeSchemaPublishWaitTimeout)
		defer cancel()
		delay := 10 * time.Millisecond
		immediate := true
		converged := false
		for waitCtx.Err() == nil {
			nextInfo, nextWrite, err := refreshWriteSchema(waitCtx, cache, dbName, name, id, write.GetVersion(), immediate)
			// Keep the latest published timestamp even if the write lookup times out.
			info = cmp.Or(nextInfo, info)
			write = cmp.Or(nextWrite, write)
			if err == nil && publishedVersion(info) == write.GetVersion() {
				converged = true
				break
			}
			if waitCtx.Err() != nil {
				break
			}
			if err != nil {
				return nil, nil, err
			}
			select {
			case <-waitCtx.Done():
			case <-time.After(delay):
			}
			immediate = false
			delay = min(2*delay, 100*time.Millisecond)
		}
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if !converged && timestamp == info.UpdateTimestamp {
			return nil, nil, merr.Wrapf(merr.ErrCollectionSchemaVersionNotReady,
				"collection %s awaits schema publication (published version %d, write version %d)",
				cmp.Or(write.GetName(), name), publishedVersion(info), write.GetVersion())
		}
	}

	if timestamp != info.UpdateTimestamp {
		name = cmp.Or(write.GetName(), name)
		mlog.Info(ctx, "collection schema mismatch", mlog.String("collectionName", name),
			mlog.Uint64("requestSchemaTs", timestamp), mlog.Uint64("collectionSchemaTs", info.UpdateTimestamp))
		return nil, nil, merr.WrapErrCollectionSchemaMisMatch(name)
	}
	return info, write, nil
}

func refreshWriteSchema(ctx context.Context, cache metacache.Cache, dbName, name string, id int64, writeVersion int32, immediate bool) (*metacache.CollectionInfo, *metacache.SchemaInfo, error) {
	var info *metacache.CollectionInfo
	if !immediate {
		var err error
		info, err = cache.GetCollectionInfo(ctx, dbName, name, id)
		if err != nil || ctx.Err() != nil {
			return info, nil, cmp.Or(ctx.Err(), err)
		}
	}
	if immediate || publishedVersion(info) != writeVersion {
		cache.RemoveCollectionsByID(ctx, id)
		if err := ctx.Err(); err != nil {
			return info, nil, err
		}
		next, err := cache.GetCollectionInfo(ctx, dbName, name, id)
		if err != nil {
			return info, nil, err
		}
		info = next
	}
	write, err := info.GetWriteSchema(ctx)
	return info, write, err
}
