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

package codec

import (
	"encoding/binary"
	"math"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// Byte 0 of a stored value is a 1-byte flags bitmask selecting the fixed-order
// optional fixed-width fields that follow:
//
//	| flags | bits                  | layout                                      | meaning                                           |
//	|-------|-----------------------|---------------------------------------------|---------------------------------------------------|
//	| 0x00  | tombstone             | [0x00]                                      | PK is deleted                                     |
//	| 0x01  | flagLive              | [0x01][PartitionID 8B BE]                   | PK's live row without TTL (or ttl_field IS NULL)  |
//	| 0x03  | flagLive|flagExpireAt | [0x03][PartitionID 8B BE][ExpireAtUs 8B BE] | PK's live row with active UTC microsecond expiry  |
//
// Bit 7 (0x80) is reserved for a future continuation/extension byte. Unknown
// bits or a missing flagLive bit on non-tombstone values are rejected as
// pkindex.ErrCorrupted.
//
// These layouts are hand-encoded, not protobuf, because they sit on the probe
// path; value_test.go pins their exact bytes. PartitionID sits at b[1:9] in
// every live entry, with zero heap allocation and zero protobuf decoding.
//
// Deletes are stored as 0x00 tombstone values rather than as engine-native
// tombstones, so that a recent delete in the generation layer masks an older
// entry in the read-only baseline layer, and survives a memtable flush into
// an SST. Bottommost merge (LWW) physically drops tombstoned keys.
const (
	tombstoneByte byte = 0x00
	flagLive      byte = 0x01
	flagExpireAt  byte = 0x02
	// Bit 7 (0x80) is reserved for future flag continuation/extension.
	knownFlags = flagLive | flagExpireAt
)

// Encoded byte sizes of live PK value layouts:
//   - 0x01 (flagLive):              1B flags + 8B big-endian PartitionID = 9 bytes
//   - 0x03 (flagLive|flagExpireAt): 1B flags + 8B big-endian PartitionID + 8B big-endian ExpireAtUs = 17 bytes
const (
	pkEntrySize    = 1 + 8
	pkEntryTTLSize = 1 + 8 + 8
)

// PKEntry is the value stored per primary key: the partition currently holding
// the live row for that PK, plus an optional UTC microsecond expiration time.
type PKEntry struct {
	PartitionID int64
	HasExpireAt bool  // false -> 9B flags=0x01; true -> 17B flags=0x03
	ExpireAtUs  int64 // UTC microseconds; full int64 range valid when HasExpireAt is true
}

// IsExpired reports whether e has an active expiration timestamp at or before
// nowUs. Matches QueryNode Expr.cpp (alive iff ttl_field IS NULL OR
// ttl_field > physical_us) and DataNode EntityFilterImpl (expired iff
// currentTime.UnixMicro() >= expirationTimeMicros).
func (e PKEntry) IsExpired(nowUs int64) bool {
	return e.HasExpireAt && nowUs >= e.ExpireAtUs
}

// ExpireAtUsFromTimeTick computes the UTC microsecond expiration timestamp for
// a row written at WAL time tick tt under collection.ttl.seconds = ttlSeconds (> 0).
// When the hybrid timestamp carries non-zero logical bits, physMs is rounded up
// by 1 ms so the primary key index never considers a row expired earlier than
// full hybrid-timestamp comparisons (at most 1 ms conservative). Overflows are
// clamped to math.MaxInt64.
func ExpireAtUsFromTimeTick(tt uint64, ttlSeconds int64) int64 {
	physMs, logical := tsoutil.ParseHybridTs(tt)
	if logical > 0 {
		physMs++
	}
	physUs := physMs * 1000 // physMs is 46-bit (+1 <= 7.04e13), so physMs*1000 never overflows int64
	if ttlSeconds <= 0 {
		return physUs
	}
	if ttlSeconds > (math.MaxInt64-physUs)/1_000_000 {
		return math.MaxInt64
	}
	return physUs + ttlSeconds*1_000_000
}

// EncodePKEntry encodes a PKEntry as either a 9-byte entry (flags=0x01) when
// !e.HasExpireAt or a 17-byte entry (flags=0x03 = flagLive|flagExpireAt) when
// e.HasExpireAt.
func EncodePKEntry(e PKEntry) []byte {
	if !e.HasExpireAt {
		b := make([]byte, pkEntrySize)
		b[0] = flagLive
		binary.BigEndian.PutUint64(b[1:9], uint64(e.PartitionID))
		return b
	}
	b := make([]byte, pkEntryTTLSize)
	b[0] = flagLive | flagExpireAt
	binary.BigEndian.PutUint64(b[1:9], uint64(e.PartitionID))
	binary.BigEndian.PutUint64(b[9:17], uint64(e.ExpireAtUs))
	return b
}

// EncodeTombstone returns the value marking a deleted PK.
func EncodeTombstone() []byte {
	return []byte{tombstoneByte}
}

// IsTombstone reports whether a stored value is the delete marker.
func IsTombstone(b []byte) bool {
	return len(b) == 1 && b[0] == tombstoneByte
}

// DecodePKEntry decodes a live value produced by EncodePKEntry (flags 0x01 or 0x03).
func DecodePKEntry(b []byte) (PKEntry, error) {
	if len(b) == 0 {
		return PKEntry{}, errors.Mark(
			errors.New("invalid pk entry: empty value"),
			pkindex.ErrCorrupted)
	}
	flags := b[0]
	if flags == tombstoneByte {
		return PKEntry{}, errors.Mark(
			errors.New("tombstone is not a PKEntry"),
			pkindex.ErrCorrupted)
	}
	if flags&flagLive == 0 || flags&^knownFlags != 0 {
		return PKEntry{}, errors.Mark(
			errors.Newf("invalid pk value flags 0x%02x", flags),
			pkindex.ErrCorrupted)
	}
	off := 1
	if len(b)-off < 8 {
		return PKEntry{}, errors.Mark(
			errors.Newf("truncated pk entry partition_id: len=%d", len(b)),
			pkindex.ErrCorrupted)
	}
	entry := PKEntry{
		PartitionID: int64(binary.BigEndian.Uint64(b[off : off+8])),
	}
	off += 8
	if flags&flagExpireAt != 0 {
		if len(b)-off < 8 {
			return PKEntry{}, errors.Mark(
				errors.Newf("truncated pk entry expire_at: len=%d", len(b)),
				pkindex.ErrCorrupted)
		}
		entry.HasExpireAt = true
		entry.ExpireAtUs = int64(binary.BigEndian.Uint64(b[off : off+8]))
		off += 8
	}
	if off != len(b) {
		return PKEntry{}, errors.Mark(
			errors.Newf("invalid pk entry length %d, want %d for flags 0x%02x", len(b), off, flags),
			pkindex.ErrCorrupted)
	}
	return entry, nil
}
