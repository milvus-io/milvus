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

// Package dedup is the write path decision of the primary key index of one
// vchannel: for autocommit row writes (KindPut), which keys already exist and
// need an all-partitions delete effect; for autocommit deletes (KindDelete),
// which keys currently exist (in any partition for common.AllPartitionsID, or
// in the concrete target partition). It reads the engine of the vchannel and
// never writes it: the observe of the WAL recovery writes it.
package dedup

import (
	"context"
	"fmt"
	"time"

	"github.com/milvus-io/milvus/internal/pkindex/codec"
)

// Decider makes the write path decisions of one vchannel.
type Decider interface {
	// Decide makes the decision for req. It registers req.PKs in the in-flight
	// set and waits for the earlier writes of the same keys before reading the
	// index. The returned WriteIntent holds that registration, which is the
	// lock of those keys until the caller reports the outcome of the downstream
	// append with exactly one of Appended and NotAppended, exactly once.
	// A zero-match KindDelete releases its registration immediately inside
	// Decide before returning. A panic between Decide and resolution ends the
	// process, like every panic on the append path.
	//
	// While the index is not ready (Config.Ready) or the writes of the
	// vchannel must wait for observe (WaitUntil), Decide returns a *WaitError
	// without registering any key. Decide never blocks on that wait itself: the
	// caller holds the WAL lock that install or observe may need.
	//
	// It fails with an error that wraps engine.ErrClosed after Close.
	Decide(ctx context.Context, req DecideRequest) (*WriteIntent, error)

	// Observe tells the decider that observe applied every write up to tt to
	// the engine. pks are the keys of the write at tt, none for a TimeTick. It
	// removes the committed entries of pks from the in-flight set (rule A: the
	// engine first, then the set) and raises the observed time tick.
	Observe(tt uint64, pks []PK)

	// WaitUntil makes writes of the vchannel wait until observe reaches tt.
	// While observe has not reached it, Decide returns a *WaitError before
	// registering or probing anything.
	WaitUntil(tt uint64)

	// SetDroppedPartitions publishes an immutable snapshot of dropped partition
	// IDs whose entries are treated as logically invisible by Decide. Passing
	// nil or an empty map clears the filter and restores the zero-decode fast
	// path when TTL is disabled.
	SetDroppedPartitions(dropped map[int64]struct{})

	// Close stops the decider: a later Decide fails. It does not wait for the
	// open intents, they end on their own, and it does not close the engine:
	// the caller does, and a probe on a closed engine fails with
	// engine.ErrClosed.
	Close()
}

// TTLMode selects how a vchannel's primary key index evaluates row expiration.
type TTLMode uint8

const (
	// TTLModeNone disables TTL expiration (all live entries use 9B 0x01).
	TTLModeNone TTLMode = iota
	// TTLModeCollectionSeconds computes expiration from write TimeTick + TTLSeconds.
	TTLModeCollectionSeconds
	// TTLModeField reads per-row UTC microsecond expiration from a TIMESTAMPTZ field.
	TTLModeField
)

// Expiration carries a per-row UTC microsecond expiration for TTLModeField writes.
type Expiration struct {
	HasExpireAt bool
	ExpireAtUs  int64
}

// Config configures a Decider.
type Config struct {
	// Ready is closed when the engine holds every record of the vchannel: its
	// committed table set is installed. Until then Decide returns *WaitError.
	// Nil means ready at once.
	Ready <-chan struct{}
	// InitialObservedTT seeds the conservative WAL clock used for TTL
	// expiration (typically PChannelIndexManager.ObservedTimeTick() at open).
	InitialObservedTT uint64
	// TTLMode selects the immutable TTL mode of this index.
	TTLMode TTLMode
	// TTLSeconds is the collection.ttl.seconds duration when TTLMode == TTLModeCollectionSeconds.
	TTLSeconds int64
}

// WaitError is returned by Decide when the write must wait before it can be
// decided: until the index is ready, and until observe reaches TimeTick.
// Nothing is registered for the write. The caller releases the WAL lock that
// install or observe may need, calls Wait, and then calls Decide again.
type WaitError struct {
	// TimeTick is the time tick that observe must reach. It is 0 when the
	// write waits only for the index to be ready.
	TimeTick uint64

	d *decider
}

func (e *WaitError) Error() string {
	if e.TimeTick == 0 {
		return fmt.Sprintf("primary key index of vchannel %s waits for its committed tables to be installed", e.d.vchannel)
	}
	return fmt.Sprintf("primary key index of vchannel %s waits for observe to reach time tick %d", e.d.vchannel, e.TimeTick)
}

// Wait blocks until the index is ready and observe reaches TimeTick. It
// returns ctx.Err() when ctx ends first, and an error that wraps
// engine.ErrClosed when the decider is closed first.
func (e *WaitError) Wait(ctx context.Context) error {
	if e.d.ready != nil {
		select {
		case <-e.d.ready:
		case <-ctx.Done():
			return ctx.Err()
		case <-e.d.stop:
			return errClosed(e.d.vchannel)
		}
	}
	return e.d.inflight.waitObserved(ctx, e.TimeTick, e.d.stop, e.d.vchannel)
}

// WriteKind selects the decision mode of Decide.
type WriteKind uint8

const (
	// KindPut is an autocommit Insert V2 or Upsert V2 row write.
	// Zero value defaults to KindPut.
	KindPut WriteKind = iota

	// KindDelete is an autocommit Delete (either single-partition or
	// AllPartitions).
	KindDelete
)

// DecideRequest describes one autocommit write in primary key index terms.
type DecideRequest struct {
	Kind WriteKind

	// PKs are the distinct primary keys of this write, in request order.
	// Callers must ensure PKs contains no duplicates; passing duplicate PKs
	// returns an internal error without registering any key.
	PKs []PK

	// PartitionIDs is used when Kind == KindPut: either a single element
	// broadcast to all keys in PKs (common single-partition batch), or one
	// partition ID per key (len == len(PKs)). Must be empty when len(PKs) == 0.
	// Ignored for KindDelete.
	PartitionIDs []int64

	// PartitionID is used when Kind == KindDelete: either a concrete target
	// partition ID to verify against, or common.AllPartitionsID (-1) to match
	// any live key regardless of partition. Ignored for KindPut.
	PartitionID int64

	// RejectOnConflict is used when Kind == KindPut: when true (Insert), if one
	// or more keys in PKs hit unexpired non-dropped rows, Decide immediately
	// aborts the in-flight registration and returns those conflicting batch
	// indices via WriteIntent.ConflictIndices(). Keys hitting expired-but-
	// uncompacted TTL rows are returned via WriteIntent.CompanionDeletePKs()
	// (when ConflictIndices is empty) so the write path can upgrade the Insert
	// to an Upsert V2 with an AllPartitions companion delete. When false
	// (Upsert), presence is TTL-agnostic so Upsert preserves delete effects on
	// expired-but-uncompacted rows.
	RejectOnConflict bool

	// Expirations is used when Kind == KindPut and TTLMode == TTLModeField:
	// empty when all rows have NULL expiration, or one entry per key
	// (len == len(PKs)). Ignored for KindDelete.
	Expirations []Expiration

	// NowTimeTick is an optional conservative lower bound on the incoming
	// write's visibility TimeTick (allocated from the cluster TSO before this
	// write allocates its own TimeTick, e.g. WriteAheadBuffer.LatestTimeTick).
	// When non-zero and Kind == KindPut with RejectOnConflict == true, Decide
	// evaluates TTL expiration against max(observedTT, NowTimeTick) without
	// advancing inflightSet.observed or waking WaitUntil, preserving Rule A
	// strictly. Ignored for Upsert and KindDelete (both are TTL-agnostic).
	NowTimeTick uint64
}

// WriteIntent is a decision that has not been confirmed yet. It belongs to one
// append and must not be shared between goroutines.
//
// CompanionDeletePKs returns the keys of a KindPut write that already exist
// (in any partition) and need an all-partitions delete effect at the same
// visibility time tick (when RejectOnConflict is false).
//
// ConflictIndices returns the strictly ascending indices into req.PKs of a
// KindPut write with RejectOnConflict=true that already exist. When non-empty,
// Decide has already released all in-flight registrations via abort().
//
// MatchedIndices returns the strictly ascending indices into req.PKs of a
// KindDelete write whose live row matches req.PartitionID (or exists in any
// partition when req.PartitionID == common.AllPartitionsID).
//
// LockWait returns how long Decide waited for earlier pending writes of the
// same keys.
//
// Appended reports that the write is durably in the WAL at time tick tt (tt > 0).
// It does not write the engine: observe applies the appended message. For
// KindPut it keeps all req.PKs in the in-flight set until observe applies them;
// for KindDelete it keeps only the matched keys and immediately drops unmatched
// keys. Panics if called on a zero-match KindDelete intent, a rejected-conflict
// KindPut intent, or with tt == 0 when a write is registered.
//
// NotAppended reports that the write did not enter the WAL (pre-physical
// rejection, IgnoreOperation, or fenced/unavailable WAL). The registration is
// removed immediately and the lock is released. On a zero-match or
// rejected-conflict intent it is a safe no-op that marks the intent resolved.
type WriteIntent struct {
	d                  *decider
	kind               WriteKind
	companionDeletePKs []PK  // KindPut (RejectOnConflict=false): PKs that already exist (any partition)
	conflictIndices    []int // KindPut (RejectOnConflict=true): strictly ascending indices into req.PKs that already exist
	matchedIndices     []int // KindDelete: strictly ascending indices into req.PKs matching PartitionID
	write              *inflightWrite
	zeroMatch          bool // KindDelete with len(req.PKs) > 0 and len(matchedIndices) == 0 (already aborted)
	rejectedConflict   bool // KindPut with RejectOnConflict and len(conflictIndices) > 0 (already aborted)
	lockWait           time.Duration
	resolved           bool
}

// PK is one primary key, either an int64 or a varchar.
// All keys of one vchannel have the same type, so the encoding carries no type tag.
type PK struct {
	varchar bool
	i       int64
	s       string
}

func Int64PK(v int64) PK { return PK{i: v} }

func VarCharPK(v string) PK { return PK{varchar: true, s: v} }

func (p PK) IsVarChar() bool { return p.varchar }

func (p PK) Int64() int64 { return p.i }

func (p PK) VarChar() string { return p.s }

// Encode returns the order-preserving key of the primary key.
func (p PK) Encode() []byte {
	if p.varchar {
		return codec.EncodeVarcharPK(p.s)
	}
	return codec.EncodeInt64PK(p.i)
}
