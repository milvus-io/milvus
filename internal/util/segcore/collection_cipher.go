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

func acquireCollectionCipherContext(properties []*commonpb.KeyValuePair, collectionID int64) (func(), error) {
	ez := hookutil.GetEzByCollProperties(properties, collectionID)
	if ez == nil {
		return nil, nil
	}
	entry := lockCollectionCipherEntry(*ez)
	defer entry.unlock(*ez)
	if entry.refs == 0 {
		pluginContext, err := hookutil.GetCollectionPluginContext(properties, collectionID)
		if err != nil {
			return nil, err
		}
		if err := PutOrRefPluginContext(ez, pluginContext.GetEncryptionKey()); err != nil {
			return nil, err
		}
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
