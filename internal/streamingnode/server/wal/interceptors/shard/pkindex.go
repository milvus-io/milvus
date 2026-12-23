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

package shard

import (
	"context"
	"fmt"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/redo"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
)

var _ interceptors.WriteGuard = (*pkIndexAdapter)(nil)

type pkIndexAttemptKey struct{}

// pkIndexAttempt carries the primary key index decision of one append attempt
// from the lock interceptor (Acquire) into the shard interceptor
// (buildUpsertWithCompanionDeletes / filterDeleteMessage) and back to the
// release callback.
type pkIndexAttempt struct {
	kind       dedup.WriteKind
	pkDataType schemapb.DataType
	// KindPut fields:
	companionDeletePKs []dedup.PK
	addedDeleteKeys    int
	// KindDelete fields:
	deleteBody          *msgpb.DeleteRequest // reused in shard to avoid double decrypt+unmarshal
	deleteKeepOffsets   []int                // nil if 0-match OR full-match without intra-batch dups
	deleteSkip          bool                 // true if 0-match
	deleteNoOpConfirmed bool                 // set in shard ONLY after CheckIfCollectionExists passes
	filteredDeleteKeys  int                  // origCount - matchedCount
}

func getPKIndexAttempt(ctx context.Context) *pkIndexAttempt {
	attempt, _ := ctx.Value(pkIndexAttemptKey{}).(*pkIndexAttempt)
	return attempt
}

func noopPKIndexRelease(error) {}

// pkIndexAdapter bridges the WAL lock and shard interceptors with the per-vchannel
// dedup.Decider resolved via InterceptorBuildParam.PKIndexLookup.
type pkIndexAdapter struct {
	lookup        interceptors.PKIndexLookup
	replicateRole func() replicateutil.Role
	metrics       *pkindexMetrics
}

func newPKIndexAdapter(param *interceptors.InterceptorBuildParam) *pkIndexAdapter {
	if param == nil || param.PKIndexLookup == nil {
		return nil
	}
	var roleFn func() replicateutil.Role
	if param.ReplicateManager != nil {
		roleFn = param.ReplicateManager.Role
	}
	return &pkIndexAdapter{
		lookup:        param.PKIndexLookup,
		replicateRole: roleFn,
		metrics:       newPKIndexMetrics(),
	}
}

// Acquire implements interceptors.WriteGuard. It runs inside the lock interceptor
// under the shared vchannel lock, before RowLock and before TimeTick allocates
// the write visibility timestamp.
func (a *pkIndexAdapter) Acquire(ctx context.Context, msg message.MutableMessage) (context.Context, func(error), error) {
	if a == nil {
		return ctx, noopPKIndexRelease, nil
	}
	switch msg.MessageType() {
	case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeDelete:
	default:
		return ctx, noopPKIndexRelease, nil
	}
	if funcutil.IsControlChannel(msg.VChannel()) || msg.ReplicateHeader() != nil {
		return ctx, noopPKIndexRelease, nil
	}
	// Let the replicate interceptor reject native writes on a secondary WAL
	// with ReplicateViolation instead of waiting on PK index readiness or probing.
	if a.replicateRole != nil && a.replicateRole() == replicateutil.RoleSecondary {
		return ctx, noopPKIndexRelease, nil
	}
	target, ok, err := a.lookup.Lookup(msg.VChannel())
	if err != nil {
		return ctx, nil, a.translateLookupError(msg.VChannel(), err)
	}
	if !ok || target.Decider == nil {
		return ctx, noopPKIndexRelease, nil
	}
	if msg.MessageType() == message.MessageTypeDelete {
		return a.acquireDelete(ctx, msg, target)
	}
	return a.acquireInsertOrUpsert(ctx, msg, target)
}

func (a *pkIndexAdapter) acquireInsertOrUpsert(ctx context.Context, msg message.MutableMessage, target interceptors.PKIndexTarget) (context.Context, func(error), error) {
	if msg.TxnContext() != nil {
		return ctx, nil, status.NewUnrecoverableError(
			"transactional %s is not supported when primary key index is enabled on vchannel %s",
			msg.MessageType(), msg.VChannel(),
		)
	}
	if msg.Version() != message.VersionV2 {
		return ctx, nil, status.NewUnrecoverableError(
			"legacy %s version %s is not supported when primary key index is enabled on vchannel %s",
			msg.MessageType(), msg.Version(), msg.VChannel(),
		)
	}

	header, err := message.ReadInsertOrUpsertHeader(msg)
	if err != nil {
		return ctx, nil, status.NewUnrecoverableError("invalid %s header on vchannel %s: %v", msg.MessageType(), msg.VChannel(), err)
	}
	projection, err := message.ReadInsertOrUpsertProjection(ctx, msg)
	if err != nil {
		return ctx, nil, status.RowWriteDecodeError(ctx, err)
	}
	pks, partIDs, err := extractUniquePKsAndPartitions(header, projection, target.PKDataType, msg.VChannel())
	if err != nil {
		return ctx, nil, err
	}

	start := time.Now()
	intent, err := target.Decider.Decide(ctx, dedup.DecideRequest{
		Kind:         dedup.KindPut,
		PKs:          pks,
		PartitionIDs: partIDs,
	})
	if err != nil {
		return ctx, nil, a.translateDecideError(ctx, msg.VChannel(), err)
	}
	a.metrics.observeDecide(time.Since(start), intent.LockWait(), len(pks), len(intent.CompanionDeletePKs()))

	attempt := &pkIndexAttempt{
		kind:               dedup.KindPut,
		pkDataType:         target.PKDataType,
		companionDeletePKs: intent.CompanionDeletePKs(),
	}
	release := func(appendErr error) {
		if appendErr == nil {
			intent.Appended(msg.TimeTick())
			if attempt.addedDeleteKeys > 0 {
				a.metrics.observeCompanionDelete(attempt.addedDeleteKeys)
			}
			return
		}
		intent.NotAppended()
	}
	return context.WithValue(ctx, pkIndexAttemptKey{}, attempt), release, nil
}

func (a *pkIndexAdapter) acquireDelete(ctx context.Context, msg message.MutableMessage, target interceptors.PKIndexTarget) (context.Context, func(error), error) {
	body, err := utility.DecodeDeleteBody(ctx, msg)
	if err != nil {
		return ctx, nil, err
	}
	// Reject SerializedExprPlan BEFORE AllPartitionsID bypass: observe panics on
	// any persisted Delete with SerializedExprPlan regardless of partition scope.
	if len(body.GetSerializedExprPlan()) > 0 {
		return ctx, nil, status.NewUnrecoverableError(
			"delete by serialized expression plan is not supported when primary key index is enabled on vchannel %s",
			msg.VChannel(),
		)
	}
	// Bypass AllPartitionsID BEFORE TxnContext check so oversized AllPartitions
	// transactional deletes continue to work unchanged. AllPartitions deletes
	// do not enter inflightSet.
	if body.GetPartitionID() == common.AllPartitionsID {
		return ctx, noopPKIndexRelease, nil
	}
	if msg.TxnContext() != nil {
		return ctx, nil, status.NewUnrecoverableError(
			"transactional single-partition delete is not supported when primary key index is enabled on vchannel %s",
			msg.VChannel(),
		)
	}

	uniquePKs, origOffsets, origCount, err := extractDedupDeletePKs(body, target.PKDataType, msg.VChannel())
	if err != nil {
		return ctx, nil, err
	}
	hasIntraBatchDups := len(uniquePKs) < origCount

	start := time.Now()
	intent, err := target.Decider.Decide(ctx, dedup.DecideRequest{
		Kind:        dedup.KindDelete,
		PKs:         uniquePKs,
		PartitionID: body.GetPartitionID(),
	})
	if err != nil {
		return ctx, nil, a.translateDecideError(ctx, msg.VChannel(), err)
	}
	matchedIndices := intent.MatchedIndices()
	matchedCount := len(matchedIndices)
	a.metrics.observeDecide(time.Since(start), intent.LockWait(), len(uniquePKs), matchedCount)

	attempt := &pkIndexAttempt{
		kind:       dedup.KindDelete,
		pkDataType: target.PKDataType,
	}
	switch {
	case matchedCount == 0:
		attempt.deleteSkip = true
		attempt.filteredDeleteKeys = origCount
	case matchedCount == len(uniquePKs) && !hasIntraBatchDups:
		// Full match without intra-batch duplicates: zero-copy passthrough.
	default:
		keepOffsets := make([]int, matchedCount)
		for k, idx := range matchedIndices {
			keepOffsets[k] = origOffsets[idx]
		}
		attempt.deleteBody = body
		attempt.deleteKeepOffsets = keepOffsets
		attempt.filteredDeleteKeys = origCount - matchedCount
	}

	release := func(appendErr error) {
		if appendErr == nil {
			intent.Appended(msg.TimeTick())
			if attempt.filteredDeleteKeys > 0 {
				a.metrics.observeDeleteFiltered(attempt.filteredDeleteKeys)
			}
			return
		}
		intent.NotAppended()
		if attempt.deleteNoOpConfirmed && status.AsStreamingError(appendErr).IsIgnoredOperation() && attempt.filteredDeleteKeys > 0 {
			a.metrics.observeDeleteFiltered(attempt.filteredDeleteKeys)
		}
	}
	return context.WithValue(ctx, pkIndexAttemptKey{}, attempt), release, nil
}

func (a *pkIndexAdapter) translateLookupError(vchannel string, err error) error {
	var waitErr pkIndexWaitError
	if errors.As(err, &waitErr) {
		return &redo.WaitRequiredError{
			Wait: func(wctx context.Context) error {
				werr := waitErr.Wait(wctx)
				if errors.Is(werr, engine.ErrClosed) {
					return nil
				}
				return werr
			},
		}
	}
	if errors.Is(err, pkindex.ErrUnavailable) {
		return status.NewInner("primary key index unavailable on vchannel %s: %v", vchannel, err)
	}
	return status.NewUnrecoverableError("primary key index lookup failed on vchannel %s: %v", vchannel, err)
}

func (a *pkIndexAdapter) translateDecideError(ctx context.Context, vchannel string, err error) error {
	var waitErr *dedup.WaitError
	if errors.As(err, &waitErr) {
		return &redo.WaitRequiredError{
			Wait: func(wctx context.Context) error {
				werr := waitErr.Wait(wctx)
				if errors.Is(werr, engine.ErrClosed) {
					// A closed decider during Wait reflects a single-vchannel
					// close (e.g. DropCollection); real WAL shutdown is handled
					// by redo's gracefulStop. Returning nil lets redo re-enter
					// waitUntilGrowingSegmentReady and surface a vchannel-scoped
					// UnrecoverableError instead of fencing the whole PChannel.
					return nil
				}
				return werr
			},
		}
	}
	// wal_adaptor detaches callerCtx (context.WithoutCancel) and merges only
	// availableCtx, so ctx.Err() != nil here strictly means WAL shutdown or
	// markUnavailable. Return OnShutdownError (without wrapping context.Canceled)
	// so local ResumableProducer resumes transparently on the reopened WAL.
	if ctx.Err() != nil {
		return status.NewOnShutdownError("wal is on shutdown while deciding primary key index on vchannel %s", vchannel)
	}
	switch {
	case errors.Is(err, pkindex.ErrUnavailable):
		return status.NewInner("primary key index unavailable on vchannel %s: %v", vchannel, err)
	case errors.Is(err, pkindex.ErrCorrupted):
		if reporter, ok := a.lookup.(pkIndexCorruptionReporter); ok {
			reporter.ReportCorrupted(vchannel, err)
		}
		return status.NewUnrecoverableError("primary key index corrupted on vchannel %s: %v", vchannel, err)
	case errors.Is(err, pkindex.ErrIO):
		return status.NewUnrecoverableError("primary key index io failed on vchannel %s: %v", vchannel, err)
	default:
		return status.NewUnrecoverableError("primary key index decision failed on vchannel %s: %v", vchannel, err)
	}
}

// pkIndexWaitError is an optional error returned by interceptors.PKIndexLookup
// when a KV primary key CreateIndex (or SwitchOver promotion barrier) is awaiting
// observe. Acquire converts it into *redo.WaitRequiredError so the write waits
// outside the WAL lock.
type pkIndexWaitError interface {
	error
	Wait(ctx context.Context) error
}

// pkIndexDDLHandler is an optional extension of interceptors.PKIndexLookup
// implemented by the WAL opener adapter to handle KV primary key index DDL
// messages under the vchannel exclusive lock.
type pkIndexDDLHandler interface {
	OnCreateIndexPending(vchannel string, indexID int64, tt uint64)
	OnDropIndexAppended(vchannel string, indexIDs []int64, tt uint64)
}

// pkIndexCorruptionReporter is an optional extension of interceptors.PKIndexLookup
// implemented by the WAL opener adapter so a Decide hitting ErrCorrupted on a
// local SST data block or engine marks the vchannel for cold wipe and triggers
// WAL reopen.
type pkIndexCorruptionReporter interface {
	ReportCorrupted(vchannel string, err error)
}

func (a *pkIndexAdapter) onCreateIndexPending(vchannel string, indexID int64, tt uint64) {
	if a == nil {
		return
	}
	if h, ok := a.lookup.(pkIndexDDLHandler); ok {
		h.OnCreateIndexPending(vchannel, indexID, tt)
	}
}

func (a *pkIndexAdapter) onDropIndexAppended(vchannel string, indexIDs []int64, tt uint64) {
	if a == nil {
		return
	}
	if h, ok := a.lookup.(pkIndexDDLHandler); ok {
		h.OnDropIndexAppended(vchannel, indexIDs, tt)
	}
}

// filterDeleteMessage applies the KindDelete decision from Acquire inside
// shard.handleDeleteMessage (after CheckIfCollectionExists has passed):
//   - 0-match: marks deleteNoOpConfirmed and returns skip=true (caller returns IgnoreOperation).
//   - full-match without intra-batch dups: returns (nil, false, nil) for zero-copy passthrough.
//   - partial-match or deduped: returns an immutable filtered Delete message.
func (a *pkIndexAdapter) filterDeleteMessage(ctx context.Context, msg message.MutableMessage) (message.MutableMessage, bool, error) {
	if a == nil {
		return nil, false, nil
	}
	attempt := getPKIndexAttempt(ctx)
	if attempt == nil || attempt.kind != dedup.KindDelete {
		return nil, false, nil
	}
	if ctx.Err() != nil {
		return nil, false, status.NewOnShutdownError("wal is on shutdown on vchannel %s", msg.VChannel())
	}
	if attempt.deleteSkip {
		attempt.deleteNoOpConfirmed = true
		return nil, true, nil
	}
	if len(attempt.deleteKeepOffsets) == 0 {
		return nil, false, nil
	}
	filtered, err := message.WithFilteredDeleteBody(ctx, msg, attempt.deleteBody, attempt.deleteKeepOffsets)
	if err != nil {
		return nil, false, status.RowWriteDecodeError(ctx, err)
	}
	return filtered, false, nil
}

// buildUpsertWithCompanionDeletes returns a new Upsert V2 message with
// companion all-partitions delete effects when the primary key index decided
// duplicate keys exist, leaving msg untouched.
func (a *pkIndexAdapter) buildUpsertWithCompanionDeletes(
	ctx context.Context,
	msg message.MutableMessage,
	readProjection func() (*message.InsertOrUpsertProjection, error),
) (message.MutableMessage, uint64, error) {
	if a == nil {
		return nil, 0, nil
	}
	attempt := getPKIndexAttempt(ctx)
	if attempt == nil || attempt.kind != dedup.KindPut || len(attempt.companionDeletePKs) == 0 {
		return nil, 0, nil
	}

	var effects []*messagespb.UpsertDeleteEffect
	var added int
	switch msg.MessageType() {
	case message.MessageTypeInsert:
		effects = []*messagespb.UpsertDeleteEffect{{
			Scope:     &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}},
			KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: pksToProtoIDs(attempt.pkDataType, attempt.companionDeletePKs)},
		}}
		added = len(attempt.companionDeletePKs)

	case message.MessageTypeUpsert:
		proj, err := readProjection()
		if err != nil {
			return nil, 0, insertOrUpsertBodyDecodeError(ctx, err)
		}
		missing := uncoveredCompanionPKs(proj, attempt.pkDataType, attempt.companionDeletePKs)
		if len(missing) == 0 {
			return nil, 0, nil
		}
		existing := proj.GetDeleteEffects()
		effects = make([]*messagespb.UpsertDeleteEffect, 0, len(existing)+1)
		effects = append(effects, existing...)
		effects = append(effects, &messagespb.UpsertDeleteEffect{
			Scope:     &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}},
			KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: pksToProtoIDs(attempt.pkDataType, missing)},
		})
		added = len(missing)

	default:
		return nil, 0, nil
	}

	upsertedMsg, delBytes, err := message.WithUpsertDeleteEffects(ctx, msg, effects)
	if err != nil {
		return nil, 0, insertOrUpsertBodyDecodeError(ctx, err)
	}
	attempt.addedDeleteKeys = added
	return upsertedMsg, delBytes, nil
}

func extractUniquePKsAndPartitions(
	header *message.InsertOrUpsertHeader,
	projection *message.InsertOrUpsertProjection,
	pkDataType schemapb.DataType,
	vchannel string,
) ([]dedup.PK, []int64, error) {
	pks, err := extractUniquePKs(projection, pkDataType, vchannel)
	if err != nil || len(pks) == 0 {
		return pks, nil, err
	}

	partitions := header.GetPartitions()
	partIdxs := projection.GetRows().GetPartitionIndexes()
	if len(partitions) == 0 {
		return nil, nil, status.NewUnrecoverableError("row-write header on vchannel %s has no partitions for %d rows", vchannel, len(pks))
	}
	if len(partIdxs) != 0 && len(partIdxs) != len(pks) {
		return nil, nil, status.NewUnrecoverableError("row-write on vchannel %s has %d partition indexes for %d rows", vchannel, len(partIdxs), len(pks))
	}
	if len(partIdxs) == 0 && len(partitions) > 1 {
		return nil, nil, status.NewUnrecoverableError("multi-partition row-write on vchannel %s is missing partition indexes", vchannel)
	}

	if len(partitions) == 1 {
		partID := partitions[0].GetPartitionId()
		if partID == common.AllPartitionsID {
			return nil, nil, status.NewUnrecoverableError("row-write on vchannel %s carries invalid AllPartitionsID", vchannel)
		}
		for _, pIdx := range partIdxs {
			if pIdx != 0 {
				return nil, nil, status.NewUnrecoverableError("row-write on vchannel %s has out-of-range partition index %d for 1 partition", vchannel, pIdx)
			}
		}
		// Broadcast single partition ID without allocating a per-row slice.
		return pks, []int64{partID}, nil
	}

	partIDs := make([]int64, len(pks))
	for i, pIdx := range partIdxs {
		if int(pIdx) >= len(partitions) {
			return nil, nil, status.NewUnrecoverableError("row-write on vchannel %s has out-of-range partition index %d for %d partitions", vchannel, pIdx, len(partitions))
		}
		partID := partitions[pIdx].GetPartitionId()
		if partID == common.AllPartitionsID {
			return nil, nil, status.NewUnrecoverableError("row-write on vchannel %s carries invalid AllPartitionsID", vchannel)
		}
		partIDs[i] = partID
	}
	return pks, partIDs, nil
}

func extractUniquePKs(projection *message.InsertOrUpsertProjection, pkDataType schemapb.DataType, vchannel string) ([]dedup.PK, error) {
	rows := projection.GetRows()
	ids := rows.GetPrimaryKeys()
	switch pkDataType {
	case schemapb.DataType_Int64:
		if ids.GetIntId() == nil {
			if len(rows.GetRowIds().GetData()) == 0 {
				return nil, nil
			}
			return nil, status.NewUnrecoverableError("primary key type mismatch on vchannel %s: expected Int64", vchannel)
		}
		data := ids.GetIntId().GetData()
		seen := make(map[int64]int, len(data))
		pks := make([]dedup.PK, len(data))
		for i, v := range data {
			if first, dup := seen[v]; dup {
				return nil, status.NewInvalidArgument("duplicate primary key at row %d and %d in a single batch on vchannel %s", first, i, vchannel)
			}
			seen[v] = i
			pks[i] = dedup.Int64PK(v)
		}
		return pks, nil

	case schemapb.DataType_VarChar:
		if ids.GetStrId() == nil {
			if len(rows.GetRowIds().GetData()) == 0 {
				return nil, nil
			}
			return nil, status.NewUnrecoverableError("primary key type mismatch on vchannel %s: expected VarChar", vchannel)
		}
		data := ids.GetStrId().GetData()
		seen := make(map[string]int, len(data))
		pks := make([]dedup.PK, len(data))
		for i, v := range data {
			if first, dup := seen[v]; dup {
				return nil, status.NewInvalidArgument("duplicate primary key at row %d and %d in a single batch on vchannel %s", first, i, vchannel)
			}
			seen[v] = i
			pks[i] = dedup.VarCharPK(v)
		}
		return pks, nil

	default:
		return nil, status.NewUnrecoverableError("unsupported primary key data type %s on vchannel %s", pkDataType, vchannel)
	}
}

func extractDedupDeletePKs(body *msgpb.DeleteRequest, pkDataType schemapb.DataType, vchannel string) (uniquePKs []dedup.PK, origOffsets []int, origCount int, err error) {
	ids := body.GetPrimaryKeys()
	switch pkDataType {
	case schemapb.DataType_Int64:
		intIDs := ids.GetIntId()
		if intIDs == nil {
			return nil, nil, 0, status.NewUnrecoverableError("delete primary key type mismatch on vchannel %s: expected Int64", vchannel)
		}
		data := intIDs.GetData()
		if len(data) == 0 {
			return nil, nil, 0, status.NewUnrecoverableError("delete message on vchannel %s has no primary keys", vchannel)
		}
		seen := make(map[int64]struct{}, len(data))
		uniquePKs = make([]dedup.PK, 0, len(data))
		origOffsets = make([]int, 0, len(data))
		for i, v := range data {
			if _, dup := seen[v]; dup {
				continue
			}
			seen[v] = struct{}{}
			uniquePKs = append(uniquePKs, dedup.Int64PK(v))
			origOffsets = append(origOffsets, i)
		}
		return uniquePKs, origOffsets, len(data), nil

	case schemapb.DataType_VarChar:
		strIDs := ids.GetStrId()
		if strIDs == nil {
			return nil, nil, 0, status.NewUnrecoverableError("delete primary key type mismatch on vchannel %s: expected VarChar", vchannel)
		}
		data := strIDs.GetData()
		if len(data) == 0 {
			return nil, nil, 0, status.NewUnrecoverableError("delete message on vchannel %s has no primary keys", vchannel)
		}
		seen := make(map[string]struct{}, len(data))
		uniquePKs = make([]dedup.PK, 0, len(data))
		origOffsets = make([]int, 0, len(data))
		for i, v := range data {
			if _, dup := seen[v]; dup {
				continue
			}
			seen[v] = struct{}{}
			uniquePKs = append(uniquePKs, dedup.VarCharPK(v))
			origOffsets = append(origOffsets, i)
		}
		return uniquePKs, origOffsets, len(data), nil

	default:
		return nil, nil, 0, status.NewUnrecoverableError("unsupported primary key data type %s on vchannel %s", pkDataType, vchannel)
	}
}

// uncoveredCompanionPKs returns the subset of companionPKs not already covered
// by an existing AllPartitions delete effect in proj. Partition-scoped delete
// effects do not cover old rows in other partitions and are ignored here.
func uncoveredCompanionPKs(proj *message.InsertOrUpsertProjection, pkDataType schemapb.DataType, companionPKs []dedup.PK) []dedup.PK {
	effects := proj.GetDeleteEffects()
	if len(effects) == 0 {
		return companionPKs
	}

	switch pkDataType {
	case schemapb.DataType_Int64:
		var covered map[int64]struct{}
		for _, effect := range effects {
			if effect.GetAllPartitions() == nil {
				continue
			}
			keys := effect.GetPrimaryKeys()
			if effect.GetAllInsertedKeys() != nil {
				keys = proj.GetRows().GetPrimaryKeys()
			}
			data := keys.GetIntId().GetData()
			if len(data) == 0 {
				continue
			}
			if covered == nil {
				covered = make(map[int64]struct{}, len(data))
			}
			for _, v := range data {
				covered[v] = struct{}{}
			}
		}
		if len(covered) == 0 {
			return companionPKs
		}
		var missing []dedup.PK
		for _, pk := range companionPKs {
			if _, ok := covered[pk.Int64()]; !ok {
				missing = append(missing, pk)
			}
		}
		return missing

	case schemapb.DataType_VarChar:
		var covered map[string]struct{}
		for _, effect := range effects {
			if effect.GetAllPartitions() == nil {
				continue
			}
			keys := effect.GetPrimaryKeys()
			if effect.GetAllInsertedKeys() != nil {
				keys = proj.GetRows().GetPrimaryKeys()
			}
			data := keys.GetStrId().GetData()
			if len(data) == 0 {
				continue
			}
			if covered == nil {
				covered = make(map[string]struct{}, len(data))
			}
			for _, v := range data {
				covered[v] = struct{}{}
			}
		}
		if len(covered) == 0 {
			return companionPKs
		}
		var missing []dedup.PK
		for _, pk := range companionPKs {
			if _, ok := covered[pk.VarChar()]; !ok {
				missing = append(missing, pk)
			}
		}
		return missing

	default:
		return companionPKs
	}
}

func pksToProtoIDs(pkDataType schemapb.DataType, pks []dedup.PK) *schemapb.IDs {
	switch pkDataType {
	case schemapb.DataType_Int64:
		data := make([]int64, len(pks))
		for i, pk := range pks {
			data[i] = pk.Int64()
		}
		return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: data}}}
	case schemapb.DataType_VarChar:
		data := make([]string, len(pks))
		for i, pk := range pks {
			data[i] = pk.VarChar()
		}
		return &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: data}}}
	default:
		panic(fmt.Sprintf("unsupported primary key data type %s", pkDataType))
	}
}

// pkindexMetrics binds the primary key index metrics to the labels of this node.
type pkindexMetrics struct {
	hits            prometheus.Counter
	misses          prometheus.Counter
	companionDelete prometheus.Counter
	deleteFiltered  prometheus.Counter
	decideDuration  prometheus.Observer
	lockWait        prometheus.Observer
}

func newPKIndexMetrics() *pkindexMetrics {
	nodeID := paramtable.GetStringNodeID()
	return &pkindexMetrics{
		hits:            metrics.StreamingNodePKIndexProbedKeysTotal.WithLabelValues(nodeID, "hit"),
		misses:          metrics.StreamingNodePKIndexProbedKeysTotal.WithLabelValues(nodeID, "miss"),
		companionDelete: metrics.StreamingNodePKIndexCompanionDeleteKeysTotal.WithLabelValues(nodeID),
		deleteFiltered:  metrics.StreamingNodePKIndexDeleteFilteredKeysTotal.WithLabelValues(nodeID),
		decideDuration:  metrics.StreamingNodePKIndexDecideDurationSeconds.WithLabelValues(nodeID),
		lockWait:        metrics.StreamingNodePKIndexLockWaitDurationSeconds.WithLabelValues(nodeID),
	}
}

func (m *pkindexMetrics) observeDecide(total, lockWait time.Duration, probed, hit int) {
	m.decideDuration.Observe(total.Seconds())
	m.lockWait.Observe(lockWait.Seconds())
	m.hits.Add(float64(hit))
	m.misses.Add(float64(probed - hit))
}

func (m *pkindexMetrics) observeCompanionDelete(keys int) {
	m.companionDelete.Add(float64(keys))
}

func (m *pkindexMetrics) observeDeleteFiltered(keys int) {
	m.deleteFiltered.Add(float64(keys))
}
