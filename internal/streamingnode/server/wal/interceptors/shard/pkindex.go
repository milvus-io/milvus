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

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/redo"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ interceptors.WriteGuard = (*pkIndexAdapter)(nil)

type pkIndexAttemptKey struct{}

// pkIndexAttempt carries the primary key index decision of one append attempt
// from the lock interceptor (Acquire) into the shard interceptor
// (buildUpsertWithCompanionDeletes) and back to the release callback.
type pkIndexAttempt struct {
	pkDataType           schemapb.DataType
	companionDeletePKs   []dedup.PK
	addedDeleteKeys      int
	rejectedBeforeAppend bool
}

func getPKIndexAttempt(ctx context.Context) *pkIndexAttempt {
	attempt, _ := ctx.Value(pkIndexAttemptKey{}).(*pkIndexAttempt)
	return attempt
}

// markRejectedBeforeAppend records that the shard interceptor rejected this
// attempt before calling the downstream append, so release can remove the
// in-flight registration immediately instead of marking it in-doubt.
func (a *pkIndexAttempt) markRejectedBeforeAppend() {
	if a != nil {
		a.rejectedBeforeAppend = true
	}
}

func noopPKIndexRelease(error) {}

// messageTimeTickOrZero returns msg.TimeTick() when a timetick has been
// assigned to msg, or 0 otherwise (calling msg.TimeTick() without _tt panics).
func messageTimeTickOrZero(msg message.MutableMessage) uint64 {
	if !msg.Properties().Exist("_tt") {
		return 0
	}
	return msg.TimeTick()
}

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
	case message.MessageTypeInsert, message.MessageTypeUpsert:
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
		var waitErr pkIndexWaitError
		if errors.As(err, &waitErr) {
			return ctx, nil, &redo.WaitRequiredError{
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
			return ctx, nil, status.NewInner("primary key index unavailable on vchannel %s: %v", msg.VChannel(), err)
		}
		return ctx, nil, status.NewUnrecoverableError("primary key index lookup failed on vchannel %s: %v", msg.VChannel(), err)
	}
	if !ok || target.Decider == nil {
		return ctx, noopPKIndexRelease, nil
	}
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

	projection, err := message.ReadInsertOrUpsertProjection(ctx, msg)
	if err != nil {
		return ctx, nil, status.RowWriteDecodeError(ctx, err)
	}
	pks, err := extractUniquePKs(projection, target.PKDataType, msg.VChannel())
	if err != nil {
		return ctx, nil, err
	}

	start := time.Now()
	intent, err := target.Decider.Decide(ctx, dedup.DecideRequest{PKs: pks})
	if err != nil {
		var waitErr *dedup.WaitError
		if errors.As(err, &waitErr) {
			return ctx, nil, &redo.WaitRequiredError{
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
		if ctx.Err() != nil {
			return ctx, nil, ctx.Err()
		}
		switch {
		case errors.Is(err, pkindex.ErrUnavailable):
			return ctx, nil, status.NewInner("primary key index unavailable on vchannel %s: %v", msg.VChannel(), err)
		case errors.Is(err, pkindex.ErrCorrupted):
			if reporter, ok := a.lookup.(pkIndexCorruptionReporter); ok {
				reporter.ReportCorrupted(msg.VChannel(), err)
			}
			return ctx, nil, status.NewUnrecoverableError("primary key index corrupted on vchannel %s: %v", msg.VChannel(), err)
		case errors.Is(err, pkindex.ErrIO):
			return ctx, nil, status.NewUnrecoverableError("primary key index io failed on vchannel %s: %v", msg.VChannel(), err)
		default:
			return ctx, nil, status.NewUnrecoverableError("primary key index decision failed on vchannel %s: %v", msg.VChannel(), err)
		}
	}
	a.metrics.observeDecide(time.Since(start), intent.LockWait(), len(pks), len(intent.CompanionDeletePKs()))

	attempt := &pkIndexAttempt{
		pkDataType:         target.PKDataType,
		companionDeletePKs: intent.CompanionDeletePKs(),
	}
	beforeTT := messageTimeTickOrZero(msg)
	release := func(appendErr error) {
		if appendErr == nil {
			intent.Appended(msg.TimeTick())
			if attempt.addedDeleteKeys > 0 {
				a.metrics.observeCompanionDelete(attempt.addedDeleteKeys)
			}
			return
		}
		newTT := messageTimeTickOrZero(msg)
		var prepErr *function.PreparationRequiredError
		if attempt.rejectedBeforeAppend ||
			newTT == 0 ||
			newTT == beforeTT ||
			errors.Is(appendErr, redo.ErrRedo) ||
			errors.As(appendErr, &prepErr) {
			intent.NotAppended()
			return
		}
		intent.InDoubt(newTT)
	}
	return context.WithValue(ctx, pkIndexAttemptKey{}, attempt), release, nil
}

// pkIndexWaitError is an optional error returned by interceptors.PKIndexLookup
// when a PRIMARY_KEY CreateIndex is awaiting observe. Acquire converts it into
// *redo.WaitRequiredError so the write waits outside the WAL lock.
type pkIndexWaitError interface {
	error
	Wait(ctx context.Context) error
}

// pkIndexDDLHandler is an optional extension of interceptors.PKIndexLookup
// implemented by the WAL opener adapter to handle PRIMARY_KEY index DDL
// messages under the vchannel exclusive lock.
type pkIndexDDLHandler interface {
	BeforeCreateIndex(vchannel string) streamingpb.VChannelWriteHistory
	OnCreateIndexAppended(ctx context.Context, vchannel string, collectionID, indexID int64, pkDataType schemapb.DataType, tt uint64, everWritten streamingpb.VChannelWriteHistory)
	OnCreateIndexPending(vchannel string, tt uint64)
	OnDropIndexAppended(vchannel string, indexIDs []int64)
}

// pkIndexCorruptionReporter is an optional extension of interceptors.PKIndexLookup
// implemented by the WAL opener adapter so a Decide hitting ErrCorrupted on a
// local SST data block or engine marks the vchannel for cold wipe and triggers
// WAL reopen.
type pkIndexCorruptionReporter interface {
	ReportCorrupted(vchannel string, err error)
}

func (a *pkIndexAdapter) beforeCreateIndex(vchannel string) streamingpb.VChannelWriteHistory {
	if a == nil {
		return streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_UNKNOWN
	}
	if h, ok := a.lookup.(pkIndexDDLHandler); ok {
		return h.BeforeCreateIndex(vchannel)
	}
	return streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_UNKNOWN
}

func (a *pkIndexAdapter) onCreateIndexAppended(
	ctx context.Context,
	vchannel string,
	collectionID, indexID, fieldID int64,
	schema *schemapb.CollectionSchema,
	tt uint64,
	everWritten streamingpb.VChannelWriteHistory,
) {
	if a == nil {
		return
	}
	h, ok := a.lookup.(pkIndexDDLHandler)
	if !ok {
		return
	}
	dt := schemapb.DataType_None
	if schema != nil {
		pkField := typeutil.GetField(schema, fieldID)
		if pkField == nil {
			pkField, _ = typeutil.GetPrimaryFieldSchema(schema)
		}
		if pkField != nil && !pkField.GetAutoID() {
			if d := pkField.GetDataType(); d == schemapb.DataType_Int64 || d == schemapb.DataType_VarChar {
				dt = d
			}
		}
	}
	h.OnCreateIndexAppended(ctx, vchannel, collectionID, indexID, dt, tt, everWritten)
}

func (a *pkIndexAdapter) onCreateIndexPending(vchannel string, tt uint64) {
	if a == nil {
		return
	}
	if h, ok := a.lookup.(pkIndexDDLHandler); ok {
		h.OnCreateIndexPending(vchannel, tt)
	}
}

func (a *pkIndexAdapter) onDropIndexAppended(vchannel string, indexIDs []int64) {
	if a == nil {
		return
	}
	if h, ok := a.lookup.(pkIndexDDLHandler); ok {
		h.OnDropIndexAppended(vchannel, indexIDs)
	}
}

// buildUpsertWithCompanionDeletes returns a new Upsert V2 message with
// companion all-partitions delete effects when the primary key index decided
// duplicate keys exist, leaving msg untouched.
//
// For Insert V2 with companion delete PKs, it returns a new Upsert V2 with one
// AllPartitions delete effect. For Upsert V2, it appends only companion delete
// PKs not already covered by an existing AllPartitions delete effect, keeping
// partition-scoped delete effects and PartialUpdateCas untouched.
//
// When no rewrite is needed, it returns (nil, 0, nil). Otherwise it returns the
// new Upsert V2 message and its normalized delete-effect byte size so the caller
// can skip re-reading the derived message's projection.
func (a *pkIndexAdapter) buildUpsertWithCompanionDeletes(
	ctx context.Context,
	msg message.MutableMessage,
	readProjection func() (*message.InsertOrUpsertProjection, error),
) (message.MutableMessage, uint64, error) {
	if a == nil {
		return nil, 0, nil
	}
	attempt := getPKIndexAttempt(ctx)
	if attempt == nil || len(attempt.companionDeletePKs) == 0 {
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
	decideDuration  prometheus.Observer
	lockWait        prometheus.Observer
}

func newPKIndexMetrics() *pkindexMetrics {
	nodeID := paramtable.GetStringNodeID()
	return &pkindexMetrics{
		hits:            metrics.StreamingNodePKIndexProbedKeysTotal.WithLabelValues(nodeID, "hit"),
		misses:          metrics.StreamingNodePKIndexProbedKeysTotal.WithLabelValues(nodeID, "miss"),
		companionDelete: metrics.StreamingNodePKIndexCompanionDeleteKeysTotal.WithLabelValues(nodeID),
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
