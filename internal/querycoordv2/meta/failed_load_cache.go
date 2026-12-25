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

package meta

import (
	"context"
	"sync"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const expireTime = 24 * time.Hour

var GlobalFailedLoadCache *FailedLoadCache

type failInfo struct {
	count    int
	err      error
	lastTime time.Time
}

type FailedLoadCache struct {
	mu sync.RWMutex
	// CollectionID, ErrorCode -> error
	records map[int64]map[int32]*failInfo
}

func NewFailedLoadCache() *FailedLoadCache {
	return &FailedLoadCache{
		records: make(map[int64]map[int32]*failInfo),
	}
}

// Get returns the most frequent load failure recorded for the collection in the
// last expireTime, or nil. An expired record is not returned even when nothing
// has called TryExpire since: not every reader does.
func (l *FailedLoadCache) Get(collectionID int64) error {
	l.mu.RLock()
	defer l.mu.RUnlock()

	info := l.mostFrequent(collectionID)
	if info == nil {
		return nil
	}
	mlog.Warn(context.TODO(), "FailedLoadCache hits failed record",
		mlog.FieldCollectionID(collectionID),
		mlog.Err(info.err),
	)
	return info.err
}

// mostFrequent returns the unexpired record of the collection with the highest
// count, or nil. The caller holds the lock.
func (l *FailedLoadCache) mostFrequent(collectionID int64) *failInfo {
	var found *failInfo
	for _, info := range l.records[collectionID] {
		if time.Since(info.lastTime) > expireTime {
			continue
		}
		if found == nil || info.count > found.count {
			found = info
		}
	}
	return found
}

func (l *FailedLoadCache) Put(collectionID int64, err error) {
	if err == nil {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	l.put(collectionID, err)
}

// put adds one occurrence of err. The caller holds the lock.
func (l *FailedLoadCache) put(collectionID int64, err error) {
	code := merr.Code(err)
	if _, ok := l.records[collectionID]; !ok {
		l.records[collectionID] = make(map[int32]*failInfo)
	}
	if _, ok := l.records[collectionID][code]; !ok {
		l.records[collectionID][code] = &failInfo{}
	}
	l.records[collectionID][code].count++
	l.records[collectionID][code].err = err
	l.records[collectionID][code].lastTime = time.Now()
	mlog.Warn(context.TODO(), "FailedLoadCache put failed record",
		mlog.FieldCollectionID(collectionID),
		mlog.Err(err),
	)
}

// RecordRelease records why QueryCoord itself is about to drop the load meta of
// a collection or of some of its partitions, for example on a load timeout.
// Without a record a missing load meta means that nobody loaded the collection.
// A record that is already there tells the cause more precisely, so it is kept,
// and its time is renewed: the load meta is dropped now, and the record has to
// outlive that by the full expireTime. Call it before the meta is removed.
func (l *FailedLoadCache) RecordRelease(collectionID int64, reason string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if info := l.mostFrequent(collectionID); info != nil {
		info.lastTime = time.Now()
		return
	}
	l.put(collectionID, merr.WrapErrServiceInternalMsg("%s", reason))
}

func (l *FailedLoadCache) Remove(collectionID int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.records, collectionID)
	mlog.Info(context.TODO(), "FailedLoadCache removes cache", mlog.FieldCollectionID(collectionID))
}

func (l *FailedLoadCache) TryExpire() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for col, infos := range l.records {
		for code, info := range infos {
			if time.Since(info.lastTime) > expireTime {
				delete(l.records[col], code)
			}
		}
		if len(l.records[col]) == 0 {
			delete(l.records, col)
			mlog.Info(context.TODO(), "FailedLoadCache expires cache", mlog.FieldCollectionID(col))
		}
	}
}
