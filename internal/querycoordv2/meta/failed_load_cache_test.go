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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestFailedLoadCache(t *testing.T) {
	GlobalFailedLoadCache = NewFailedLoadCache()

	colID := int64(0)
	mockErr := merr.WrapErrServiceMemoryLimitExceeded(0, 0)

	GlobalFailedLoadCache.Put(colID, nil)
	err := GlobalFailedLoadCache.Get(colID)
	assert.NoError(t, err)

	GlobalFailedLoadCache.Put(colID, mockErr)
	err = GlobalFailedLoadCache.Get(colID)
	assert.Equal(t, merr.Code(merr.ErrServiceMemoryLimitExceeded), merr.Code(err))

	GlobalFailedLoadCache.Remove(colID)
	err = GlobalFailedLoadCache.Get(colID)
	assert.Equal(t, commonpb.ErrorCode_Success, merr.Status(err).ErrorCode)

	GlobalFailedLoadCache.Put(colID, mockErr)
	GlobalFailedLoadCache.mu.Lock()
	GlobalFailedLoadCache.records[colID][merr.Code(mockErr)].lastTime = time.Now().Add(-expireTime * 2)
	GlobalFailedLoadCache.mu.Unlock()
	GlobalFailedLoadCache.TryExpire()
	err = GlobalFailedLoadCache.Get(colID)
	assert.Equal(t, commonpb.ErrorCode_Success, merr.Status(err).ErrorCode)
}

func TestFailedLoadCacheRecordRelease(t *testing.T) {
	const colID = int64(1)
	cache := NewFailedLoadCache()

	cache.RecordRelease(colID, "load collection timeout")
	err := cache.Get(colID)
	assert.ErrorIs(t, err, merr.ErrServiceInternal)
	assert.Contains(t, err.Error(), "load collection timeout")

	// the cause that a failed task recorded is more precise and is kept
	cache.Remove(colID)
	cache.Put(colID, merr.WrapErrServiceMemoryLimitExceeded(0, 0))
	cache.RecordRelease(colID, "load collection timeout")
	assert.ErrorIs(t, cache.Get(colID), merr.ErrServiceMemoryLimitExceeded)
	assert.Len(t, cache.records[colID], 1)

	// not initialized, as in unit tests of other packages
	var none *FailedLoadCache
	assert.NotPanics(t, func() { none.RecordRelease(colID, "ignored") })
}

// GetShardLeaders reads the cache for every search and query and never calls
// TryExpire, so the 24 hours must hold on the read itself.
func TestFailedLoadCacheExpiresOnRead(t *testing.T) {
	const colID = int64(2)
	cache := NewFailedLoadCache()
	oom := merr.WrapErrServiceMemoryLimitExceeded(0, 0)
	age := func(err error, d time.Duration) {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		cache.records[colID][merr.Code(err)].lastTime = time.Now().Add(-d)
	}

	cache.Put(colID, oom)
	age(oom, expireTime*2)
	assert.NoError(t, cache.Get(colID), "an expired record is not returned before TryExpire runs")

	// an expired record does not hide a fresh one with a lower count
	cache.Put(colID, oom) // count 2, renewed
	age(oom, expireTime*2)
	cache.Put(colID, merr.WrapErrServiceInternalMsg("fresh"))
	assert.ErrorIs(t, cache.Get(colID), merr.ErrServiceInternal)
}

// A record close to its expiry must not make RecordRelease a no-op: the load
// meta is dropped now, and a TryExpire shortly after would leave nothing behind.
func TestFailedLoadCacheRecordReleaseRenews(t *testing.T) {
	const colID = int64(3)
	cache := NewFailedLoadCache()
	oom := merr.WrapErrServiceMemoryLimitExceeded(0, 0)
	setAge := func(d time.Duration) {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		cache.records[colID][merr.Code(oom)].lastTime = time.Now().Add(-d)
	}

	// nearly expired: kept, and renewed
	cache.Put(colID, oom)
	setAge(expireTime - time.Second)
	cache.RecordRelease(colID, "load collection timeout")
	setAgeDone := cache.records[colID][merr.Code(oom)].lastTime
	assert.WithinDuration(t, time.Now(), setAgeDone, time.Minute)
	assert.Equal(t, 1, cache.records[colID][merr.Code(oom)].count, "renewing is not another failure")
	cache.TryExpire()
	assert.ErrorIs(t, cache.Get(colID), merr.ErrServiceMemoryLimitExceeded)

	// already expired: the release is recorded
	setAge(expireTime * 2)
	cache.RecordRelease(colID, "load collection timeout")
	cache.TryExpire()
	err := cache.Get(colID)
	assert.ErrorIs(t, err, merr.ErrServiceInternal)
	assert.ErrorContains(t, err, "load collection timeout")
}
