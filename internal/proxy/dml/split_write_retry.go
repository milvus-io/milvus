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

package dml

import (
	"context"
	"slices"
	"time"

	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// A WAL append commits all messages for one physical vchannel together.
// Retain original offsets, since a later split may change even an unchanged
// sibling's channel index. nil pending means the first (full) attempt.
type splitWriteRows struct {
	pending  map[int]struct{}
	sent     map[string][]int
	messages [][]int
}

func (r *splitWriteRows) include(physical string, offset int) bool {
	if r == nil {
		return true
	}
	if r.pending != nil {
		if _, ok := r.pending[offset]; !ok {
			return false
		}
	}
	if r.sent == nil {
		r.sent = map[string][]int{}
	}
	r.sent[physical] = append(r.sent[physical], offset)
	return true
}

func (r *splitWriteRows) resetMessages() {
	if r != nil {
		r.messages = nil
	}
}

func (r *splitWriteRows) recordMessage(offsets []int) {
	if r != nil {
		r.messages = append(r.messages, slices.Clone(offsets))
	}
}

func (r *splitWriteRows) retry(refused map[string]bool) {
	r.pending = map[int]struct{}{}
	for name, rows := range r.sent {
		if refused[name] {
			for _, row := range rows {
				r.pending[row] = struct{}{}
			}
		}
	}
	r.sent = nil
	r.messages = nil
}

func (r *splitWriteRows) retryOffsets(offsets ...[]int) {
	r.pending = map[int]struct{}{}
	for _, slice := range offsets {
		for _, row := range slice {
			r.pending[row] = struct{}{}
		}
	}
	r.sent = nil
	r.messages = nil
}

func isSplitRefusal(err error) bool {
	return metacache.IsSplitRefusalError(err)
}

func resolveWriteSchemaWithSplitRefresh(ctx context.Context, cache Cache, dbName string, collID int64, colInfo *collectionInfo) (*collectionInfo, *schemaInfo, error) {
	schema, err := colInfo.GetWriteSchema(ctx)
	if !isSplitRefusal(err) {
		return colInfo, schema, err
	}
	var refreshed *collectionInfo
	if colInfo.UpdateTimestamp != 0 {
		cached, err := cache.GetCollectionInfo(ctx, dbName, "", collID)
		if err != nil {
			return nil, nil, err
		}
		if cached.UpdateTimestamp > colInfo.UpdateTimestamp {
			refreshed = cached
		}
	}
	if refreshed == nil {
		cache.RemoveCollectionsByID(ctx, collID)
		refreshed, err = cache.GetCollectionInfo(ctx, dbName, "", collID)
		if err != nil {
			return nil, nil, err
		}
	}
	schema, err = refreshed.GetWriteSchema(ctx)
	return refreshed, schema, err
}

// An ambiguous or unrelated failure takes precedence over a routing refusal.
// A split retry may only submit groups that the WAL definitively rejected.
func splitRejections(msgs []message.MutableMessage, resp types.AppendResponses) (map[string]bool, error) {
	if len(msgs) != len(resp.Responses) {
		return nil, merr.WrapErrServiceInternalMsg("append response count does not match the submitted messages")
	}
	var refused map[string]bool
	var otherError, casError error
	for i, reply := range resp.Responses {
		if reply.Error == nil {
			continue
		}
		if !isSplitRefusal(reply.Error) {
			if status.IsAppendOutcomeUnknown(reply.Error) || status.AsStreamingError(reply.Error).IsTxnNotFound() {
				return nil, merr.Wrapf(merr.ErrServiceWriteOutcomeUnknown, "vchannel=%s", msgs[i].VChannel())
			}
			if isPartialUpdateCASRetry(reply.Error) {
				casError = reply.Error
			} else if otherError == nil {
				otherError = reply.Error
			}
			continue
		}
		if refused == nil {
			refused = map[string]bool{}
		}
		refused[msgs[i].VChannel()] = true
	}
	if otherError != nil {
		return nil, otherError
	}
	if casError != nil {
		return nil, casError
	}
	if len(refused) > 0 {
		for i, reply := range resp.Responses {
			if reply.Error == nil && refused[msgs[i].VChannel()] {
				return nil, merr.Wrapf(merr.ErrServiceWriteOutcomeUnknown, "contradictory append results for vchannel %s", msgs[i].VChannel())
			}
		}
	}
	return refused, nil
}

var (
	splitWriteRetryBaseDelay          = 50 * time.Millisecond
	splitWriteRetryMaxDelay           = 500 * time.Millisecond
	splitWriteRetryMaxStalledAttempts = 60
	splitWriteRetryMaxTotalAttempts   = 120
)

type splitRouteRetry struct {
	knownUpdateTS   uint64
	attempts        int
	stalledAttempts int
	hasLastTS       bool
	lastUpdateTS    uint64
}

func newSplitRouteRetry(knownUpdateTS uint64) splitRouteRetry {
	return splitRouteRetry{knownUpdateTS: knownUpdateTS}
}

func (r *splitRouteRetry) refresh(ctx context.Context, cache Cache, collectionID int64) (*collectionInfo, error) {
	if r.attempts >= splitWriteRetryMaxTotalAttempts {
		return nil, merr.WrapErrServiceNotReadyMsg("collection %d shard split routing retry limit (%d) exceeded", collectionID, r.attempts)
	}
	info, err := refreshSplitRoute(ctx, cache, collectionID, r.attempts, r.knownUpdateTS)
	if err != nil {
		return nil, err
	}
	r.attempts++
	r.knownUpdateTS = info.UpdateTimestamp
	if r.hasLastTS && info.UpdateTimestamp == r.lastUpdateTS {
		r.stalledAttempts++
		if r.stalledAttempts >= splitWriteRetryMaxStalledAttempts {
			return nil, merr.WrapErrServiceNotReadyMsg("collection %d shard split routing did not advance after %d retries", collectionID, r.stalledAttempts)
		}
	} else {
		r.hasLastTS = true
		r.lastUpdateTS = info.UpdateTimestamp
		r.stalledAttempts = 0
	}
	return info, nil
}

func refreshSplitRoute(ctx context.Context, cache Cache, collectionID int64, attempt int, knownTS uint64) (*collectionInfo, error) {
	delay := min(splitWriteRetryMaxDelay, splitWriteRetryBaseDelay<<min(attempt, 4))
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
	}
	if knownTS != 0 {
		cached, err := cache.GetCollectionInfo(ctx, "", "", collectionID)
		if err != nil {
			return nil, err
		}
		if cached.UpdateTimestamp > knownTS {
			return cached, nil
		}
	}
	cache.RemoveCollectionsByID(ctx, collectionID)
	return cache.GetCollectionInfo(ctx, "", "", collectionID)
}
