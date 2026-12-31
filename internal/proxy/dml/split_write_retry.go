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

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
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

func (r *splitWriteRows) pendingOffsets() []int {
	if r == nil || len(r.pending) == 0 {
		return nil
	}
	offsets := make([]int, 0, len(r.pending))
	for row := range r.pending {
		offsets = append(offsets, row)
	}
	slices.Sort(offsets)
	return offsets
}

func isSplitRefusal(err error) bool {
	return metacache.IsSplitRefusalError(err)
}

// triggersAutomaticClientReplay reports whether returning err to a client SDK
// can trigger an automatic whole-request replay (either via Status.Retriable or
// via SDK schema-cache invalidation retry on ErrCollectionSchemaMismatch).
func triggersAutomaticClientReplay(err error) bool {
	return merr.IsRetryableErr(err) || errors.Is(err, merr.ErrCollectionSchemaMismatch)
}

func resolveWriteSchemaWithSplitRefresh(ctx context.Context, cache Cache, dbName string, collID int64, colInfo *collectionInfo) (*collectionInfo, *schemaInfo, error) {
	schema, err := colInfo.GetWriteSchema(ctx)
	if !isSplitRefusal(err) {
		return colInfo, schema, err
	}
	retry := metacache.NewImmediateSplitRefusalRetry(colInfo.UpdateTimestamp)
	for isSplitRefusal(err) {
		colInfo, err = retry.RefreshCollection(ctx, cache, dbName, collID)
		if err != nil {
			return nil, nil, err
		}
		schema, err = colInfo.GetWriteSchema(ctx)
	}
	return colInfo, schema, err
}

type splitAppendOutcome struct {
	refused      map[string]bool
	refusalErrs  map[string]error
	err          error
	hasCommitted bool
	hasIgnored   bool
}

// evaluateSplitAppend reduces an aligned AppendResponses batch in a single pass.
// ErrServiceWriteOutcomeUnknown takes precedence over other non-refusal errors,
// which in turn take precedence over routing refusals and retryable CAS conflicts.
// hasCommitted and hasIgnored are recorded across all responses regardless of
// ordering so callers can project automatic-replay errors after same-round commits.
func evaluateSplitAppend(msgs []message.MutableMessage, resp types.AppendResponses, allowIgnore bool) splitAppendOutcome {
	if len(msgs) != len(resp.Responses) {
		return splitAppendOutcome{err: merr.WrapErrServiceInternalMsg("append response count does not match the submitted messages")}
	}
	var out splitAppendOutcome
	var unknownErr, otherError, casError error
	for i, reply := range resp.Responses {
		if reply.Error == nil {
			out.hasCommitted = true
			continue
		}
		if allowIgnore && status.AsStreamingError(reply.Error).IsIgnoredOperation() {
			out.hasIgnored = true
			continue
		}
		if !isSplitRefusal(reply.Error) {
			if status.IsAppendOutcomeUnknown(reply.Error) || status.AsStreamingError(reply.Error).IsTxnNotFound() {
				if unknownErr == nil {
					unknownErr = merr.Wrapf(merr.ErrServiceWriteOutcomeUnknown, "vchannel=%s", msgs[i].VChannel())
				}
			} else if isPartialUpdateCASRetry(reply.Error) {
				if casError == nil {
					casError = reply.Error
				}
			} else if otherError == nil {
				otherError = reply.Error
			}
			continue
		}
		if out.refused == nil {
			out.refused = map[string]bool{}
			out.refusalErrs = map[string]error{}
		}
		vc := msgs[i].VChannel()
		out.refused[vc] = true
		if prev, exists := out.refusalErrs[vc]; !exists || status.AsStreamingError(reply.Error).IsShardFenced() && !status.AsStreamingError(prev).IsShardFenced() {
			out.refusalErrs[vc] = reply.Error
		}
	}
	if unknownErr != nil {
		out.refused = nil
		out.refusalErrs = nil
		out.err = unknownErr
		return out
	}
	if otherError != nil {
		out.refused = nil
		out.refusalErrs = nil
		out.err = otherError
		return out
	}
	if len(out.refused) > 0 {
		for i, reply := range resp.Responses {
			completed := reply.Error == nil || (allowIgnore && status.AsStreamingError(reply.Error).IsIgnoredOperation())
			if completed && out.refused[msgs[i].VChannel()] {
				out.refused = nil
				out.refusalErrs = nil
				out.err = merr.Wrapf(merr.ErrServiceWriteOutcomeUnknown, "contradictory append results for vchannel %s", msgs[i].VChannel())
				return out
			}
		}
	}
	if casError != nil {
		out.err = casError
	}
	return out
}

// An ambiguous or unrelated failure takes precedence over a routing refusal.
// A split retry may only submit groups that the WAL definitively rejected.
func splitRejections(msgs []message.MutableMessage, resp types.AppendResponses) (map[string]bool, error) {
	out := evaluateSplitAppend(msgs, resp, false)
	return out.refused, out.err
}

type splitRouteRetry struct {
	inner metacache.SplitRefusalRetry
}

func newSplitRouteRetry(knownUpdateTS uint64) splitRouteRetry {
	return splitRouteRetry{inner: metacache.NewSplitRefusalRetry(knownUpdateTS)}
}

func (r *splitRouteRetry) refresh(ctx context.Context, cache Cache, collectionID int64) (*collectionInfo, error) {
	return r.inner.RefreshCollection(ctx, cache, "", collectionID)
}

// refreshRefused resolves ROUTING_STALE directly from each refused shard's
// StreamingNode (mirroring AlterCollection's SN write-schema lookup) and only
// falls back to RootCoord DescribeCollection on SHARD_FENCED or when SN no
// longer reports VCHANNEL_STATE_SPLIT_SOURCE_PREPARING.
func (r *splitRouteRetry) refreshRefused(
	ctx context.Context,
	cache Cache,
	collectionID int64,
	currentVChannels []string,
	currentRoute *routing.WriteRoute,
	refusalErrs map[string]error,
) (*collectionInfo, error) {
	needCoordRefresh := len(refusalErrs) == 0
	var staleVChannels []string
	for vc, err := range refusalErrs {
		if status.AsStreamingError(err).IsRoutingStale() {
			staleVChannels = append(staleVChannels, vc)
		} else {
			needCoordRefresh = true
		}
	}
	slices.Sort(staleVChannels)

	var info *collectionInfo
	if needCoordRefresh {
		var err error
		info, err = r.refresh(ctx, cache, collectionID)
		if err != nil {
			return nil, err
		}
	}

	for _, vc := range staleVChannels {
		if info != nil && info.WriteRoute != nil && info.WriteRoute.Target(vc).LogicalVChannel != vc {
			continue
		}
		state, err := streaming.WAL().SchemaClient().GetCurrentWriteState(ctx, vc)
		if err != nil || state.VChannelState != streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING || state.Split == nil || len(state.Split.GetTargetVchannels()) != 2 {
			if !needCoordRefresh {
				return r.refresh(ctx, cache, collectionID)
			}
			continue
		}
		if currentRoute != nil {
			targets := [2]string{state.Split.TargetVchannels[0], state.Split.TargetVchannels[1]}
			if _, changed, checkErr := currentRoute.WithPreparingShard(
				currentVChannels,
				state.Split.GetSourceVchannel(),
				targets,
				state.Split.GetShardModulus(),
				state.Split.GetFirstTargetResidues(),
				state.Split.GetSecondTargetResidues(),
			); checkErr != nil || !changed {
				if !needCoordRefresh {
					return r.refresh(ctx, cache, collectionID)
				}
				continue
			}
		}
		base := info
		if base == nil && len(currentVChannels) > 0 {
			base = &collectionInfo{
				CollID:          collectionID,
				VChannels:       currentVChannels,
				WriteRoute:      currentRoute,
				UpdateTimestamp: r.inner.KnownUpdateTS(),
			}
		}
		patched, _, patchErr := metacache.PatchPreparingShardSplit(ctx, cache, "", collectionID, base, state.Split)
		if patchErr != nil {
			if !needCoordRefresh {
				return r.refresh(ctx, cache, collectionID)
			}
			continue
		}
		info = patched
	}
	if info != nil {
		return info, nil
	}
	return r.refresh(ctx, cache, collectionID)
}

func refreshUnsupportedSplitRefusal(
	ctx context.Context,
	cache Cache,
	collectionID int64,
	base *collectionInfo,
	staleVChannels []string,
	hasFenced bool,
) {
	if hasFenced || len(staleVChannels) == 0 {
		cache.RemoveCollectionsByID(ctx, collectionID)
		return
	}
	slices.Sort(staleVChannels)
	patchedAny := false
	cur := base
	for _, vc := range slices.Compact(staleVChannels) {
		state, err := streaming.WAL().SchemaClient().GetCurrentWriteState(ctx, vc)
		if err != nil || state.VChannelState != streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING || state.Split == nil {
			cache.RemoveCollectionsByID(ctx, collectionID)
			return
		}
		patched, _, patchErr := metacache.PatchPreparingShardSplit(ctx, cache, "", collectionID, cur, state.Split)
		if patchErr != nil || patched == nil || patched.WriteRoute == nil {
			cache.RemoveCollectionsByID(ctx, collectionID)
			return
		}
		cur = patched
		patchedAny = true
	}
	if !patchedAny {
		cache.RemoveCollectionsByID(ctx, collectionID)
	}
}

func refreshSplitRoute(ctx context.Context, cache Cache, collectionID int64, attempt int, knownTS uint64) (*collectionInfo, error) {
	if err := metacache.WaitSplitRefusalBackoff(ctx, attempt); err != nil {
		return nil, err
	}
	return metacache.RefreshCollectionOnce(ctx, cache, "", collectionID, knownTS)
}
