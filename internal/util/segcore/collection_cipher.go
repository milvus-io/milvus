package segcore

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

// Native cipher Update(empty) removes the entire context. Collection shells
// from different schemas, load configurations and SN runtimes must therefore
// share ownership of that context, independently of their View reference counts.
var collectionCipherContexts = struct {
	sync.Mutex
	entries map[hookutil.EZ]*collectionCipherEntry
}{entries: make(map[hookutil.EZ]*collectionCipherEntry)}

type collectionCipherEntry struct {
	mu      sync.Mutex
	refs    int // live consumers, protected by mu
	waiters int // operations holding or waiting for mu, protected by collectionCipherContexts
}

func lockCollectionCipherEntry(ez hookutil.EZ) *collectionCipherEntry {
	collectionCipherContexts.Lock()
	entry := collectionCipherContexts.entries[ez]
	if entry == nil {
		entry = &collectionCipherEntry{}
		collectionCipherContexts.entries[ez] = entry
	}
	entry.waiters++
	collectionCipherContexts.Unlock()

	entry.mu.Lock()
	return entry
}

func (entry *collectionCipherEntry) unlock(ez hookutil.EZ) {
	collectionCipherContexts.Lock()
	entry.waiters--
	if entry.waiters == 0 && entry.refs == 0 {
		delete(collectionCipherContexts.entries, ez)
	}
	collectionCipherContexts.Unlock()
	entry.mu.Unlock()
}

// Serialize key lookup and publication with the last release for this EZ.
func refreshCollectionCipherContextLocked(properties []*commonpb.KeyValuePair, ez *hookutil.EZ) error {
	pluginContext, err := hookutil.GetCollectionPluginContext(properties, ez.CollectionID)
	if err != nil {
		return err
	}
	return PutOrRefPluginContext(ez, pluginContext.GetEncryptionKey())
}

// RefreshCollectionCipherContext updates a live collection's keyset without
// acquiring another native collection reference.
func RefreshCollectionCipherContext(properties []*commonpb.KeyValuePair, collectionID int64) error {
	ez := hookutil.GetEzByCollProperties(properties, collectionID)
	if ez == nil {
		return nil
	}
	entry := lockCollectionCipherEntry(*ez)
	defer entry.unlock(*ez)
	if entry.refs == 0 {
		return nil
	}
	return refreshCollectionCipherContextLocked(properties, ez)
}

func acquireCollectionCipherContext(properties []*commonpb.KeyValuePair, collectionID int64) (func(), error) {
	ez := hookutil.GetEzByCollProperties(properties, collectionID)
	if ez == nil {
		return nil, nil
	}
	entry := lockCollectionCipherEntry(*ez)
	defer entry.unlock(*ez)
	// EZ keys can rotate while earlier Views still hold the context.
	if err := refreshCollectionCipherContextLocked(properties, ez); err != nil {
		if entry.refs == 0 {
			return nil, err
		}
		// A live shell pins the registered keyset for new consumers such as growing segments.
		mlog.Warn(context.TODO(), "failed to refresh collection cipher context; keeping existing context",
			mlog.Int64("collectionID", collectionID), mlog.Err(err))
	}
	entry.refs++
	return func() {
		entry := lockCollectionCipherEntry(*ez)
		defer entry.unlock(*ez)
		entry.refs--
		if entry.refs == 0 {
			if err := UnRefPluginContext(ez); err != nil {
				mlog.Error(context.TODO(), "failed to release collection cipher context",
					mlog.Int64("collectionID", collectionID), mlog.Err(err))
			}
		}
	}, nil
}
