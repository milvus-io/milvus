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
// vchannel: which keys of an autocommit row write already exist and need an
// all-partitions delete effect. It reads the engine of the vchannel and never
// writes it: the observe of the WAL recovery writes it.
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
	// append with exactly one of Appended, NotAppended and InDoubt, exactly
	// once. A panic between Decide and that call ends the process, like every
	// panic on the append path.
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
	// engine first, then the set), raises the observed time tick and removes
	// the in-doubt entries that it passed.
	Observe(tt uint64, pks []PK)

	// WaitUntil makes writes of the vchannel wait until observe reaches tt.
	// While observe has not reached it, Decide returns a *WaitError before
	// registering or probing anything.
	WaitUntil(tt uint64)

	// Close stops the decider: a later Decide fails. It does not wait for the
	// open intents, they end on their own, and it does not close the engine:
	// the caller does, and a probe on a closed engine fails with
	// engine.ErrClosed.
	Close()
}

// Config configures a Decider.
type Config struct {
	// Ready is closed when the engine holds every record of the vchannel: its
	// committed table set is installed. Until then Decide returns *WaitError.
	// Nil means ready at once.
	Ready <-chan struct{}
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

// DecideRequest describes one autocommit row write in primary key index terms.
type DecideRequest struct {
	PKs []PK
}

// WriteIntent is a decision that has not been confirmed yet. It belongs to one
// append and must not be shared between goroutines.
//
// CompanionDeletePKs returns the keys of the write that already exist and need
// an all-partitions delete effect at the same visibility time tick.
//
// LockWait returns how long Decide waited for the earlier writes of the same keys.
//
// Appended reports that the write is in the WAL at time tick tt. It does not
// write the engine: observe applies the appended message. It fills in the time
// tick, releasing the lock of its keys while keeping them in the in-flight set
// until observe applies them.
//
// NotAppended reports that the append failed and is known not to be in the WAL,
// a redo for example. The registration is removed immediately and the lock is
// released.
//
// InDoubt reports that the append failed but may be in the WAL at a time tick
// up to tt. tt must not be 0. The keys stay present in the in-flight set until
// observe passes tt, and no longer block other writes.
type WriteIntent struct {
	d                  *decider
	companionDeletePKs []PK
	write              *inflightWrite // the registration in the in-flight set; nil when req.PKs is empty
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

// lockKey returns the key of the primary key in the in-flight set: the value of
// an int64 key, or the 64-bit FNV-1a hash of a varchar key. Two varchar keys
// with the same hash share one key in the set. That only adds a wait for the
// other key and a companion delete of a key that may not exist, both safe.
func (p PK) lockKey() uint64 {
	if !p.varchar {
		return uint64(p.i)
	}
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(p.s); i++ {
		h ^= uint64(p.s[i])
		h *= prime64
	}
	return h
}
