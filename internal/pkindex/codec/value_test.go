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
	"encoding/hex"
	"math"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestPKEntryRoundtrip(t *testing.T) {
	ids := []int64{0, 1, -1, math.MaxInt64, math.MinInt64, 445566}
	for _, partID := range ids {
		want := PKEntry{PartitionID: partID}
		enc := EncodePKEntry(want)
		assert.Len(t, enc, pkEntrySize)
		dec, err := DecodePKEntry(enc)
		assert.NoError(t, err)
		assert.Equal(t, want, dec)
	}
}

func TestPKEntryTTLRoundtrip(t *testing.T) {
	partIDs := []int64{0, 1, -1, math.MaxInt64, math.MinInt64}
	expires := []int64{math.MinInt64, -1_000_000, -1, 0, 1, 1_700_000_000_123_456, math.MaxInt64}
	for _, partID := range partIDs {
		for _, exp := range expires {
			want := PKEntry{
				PartitionID: partID,
				HasExpireAt: true,
				ExpireAtUs:  exp,
			}
			enc := EncodePKEntry(want)
			assert.Len(t, enc, pkEntryTTLSize)
			dec, err := DecodePKEntry(enc)
			assert.NoError(t, err)
			assert.Equal(t, want, dec)
		}
	}
}

func TestPKEntryIsExpired(t *testing.T) {
	noTTL := PKEntry{PartitionID: 1}
	assert.False(t, noTTL.IsExpired(math.MinInt64))
	assert.False(t, noTTL.IsExpired(0))
	assert.False(t, noTTL.IsExpired(math.MaxInt64))

	withTTL := PKEntry{PartitionID: 1, HasExpireAt: true, ExpireAtUs: 1000}
	assert.False(t, withTTL.IsExpired(999))
	assert.True(t, withTTL.IsExpired(1000))
	assert.True(t, withTTL.IsExpired(1001))

	zeroTTL := PKEntry{PartitionID: 1, HasExpireAt: true, ExpireAtUs: 0}
	assert.False(t, zeroTTL.IsExpired(-1))
	assert.True(t, zeroTTL.IsExpired(0))
	assert.True(t, zeroTTL.IsExpired(1))

	negTTL := PKEntry{PartitionID: 1, HasExpireAt: true, ExpireAtUs: -1_000_000}
	assert.False(t, negTTL.IsExpired(-1_000_001))
	assert.True(t, negTTL.IsExpired(-1_000_000))
	assert.True(t, negTTL.IsExpired(0))
}

func TestExpireAtUsFromTimeTick(t *testing.T) {
	const baseMs int64 = 1_700_000_000_123
	ttZeroLogical := tsoutil.ComposeTS(baseMs, 0)
	ttNonZeroLogical := tsoutil.ComposeTS(baseMs, 42)
	ttMaxLogical := tsoutil.ComposeTS(baseMs, (1<<18)-1)

	// logical == 0 keeps exact physMs.
	assert.Equal(t, baseMs*1000, ExpireAtUsFromTimeTick(ttZeroLogical, 0))
	assert.Equal(t, baseMs*1000, ExpireAtUsFromTimeTick(ttZeroLogical, -5))
	assert.Equal(t, baseMs*1000+3600*1_000_000, ExpireAtUsFromTimeTick(ttZeroLogical, 3600))

	// logical > 0 rounds physMs up by 1 ms (conservative hybrid-TS boundary).
	assert.Equal(t, (baseMs+1)*1000, ExpireAtUsFromTimeTick(ttNonZeroLogical, 0))
	assert.Equal(t, (baseMs+1)*1000, ExpireAtUsFromTimeTick(ttNonZeroLogical, -5))
	assert.Equal(t, (baseMs+1)*1000+3600*1_000_000, ExpireAtUsFromTimeTick(ttNonZeroLogical, 3600))
	assert.Equal(t, (baseMs+1)*1000+3600*1_000_000, ExpireAtUsFromTimeTick(ttMaxLogical, 3600))

	// Exact boundary without overflow vs clamping to math.MaxInt64 on overflow.
	maxDeltaSecs := (math.MaxInt64 - (baseMs+1)*1000) / 1_000_000
	assert.Equal(t, (baseMs+1)*1000+maxDeltaSecs*1_000_000, ExpireAtUsFromTimeTick(ttNonZeroLogical, maxDeltaSecs))
	assert.Equal(t, int64(math.MaxInt64), ExpireAtUsFromTimeTick(ttNonZeroLogical, maxDeltaSecs+1))
	assert.Equal(t, int64(math.MaxInt64), ExpireAtUsFromTimeTick(ttNonZeroLogical, math.MaxInt64))
	// Max uint64 hybrid timestamp with max logical bits must not overflow physMs*1000.
	assert.Equal(t, int64(math.MaxInt64), ExpireAtUsFromTimeTick(math.MaxUint64, math.MaxInt64))
	assert.Positive(t, ExpireAtUsFromTimeTick(math.MaxUint64, 0))
}

func TestTombstone(t *testing.T) {
	assert.True(t, IsTombstone(EncodeTombstone()))
	assert.False(t, IsTombstone(EncodePKEntry(PKEntry{PartitionID: 2})))
	assert.False(t, IsTombstone(EncodePKEntry(PKEntry{PartitionID: 2, HasExpireAt: true, ExpireAtUs: 100})))
	assert.False(t, IsTombstone(nil))
}

func TestDecodePKEntryInvalid(t *testing.T) {
	// empty, short, and over-long 0x01 and 0x02 buffers
	short8 := make([]byte, 8)
	short8[0] = byte(valueKindPKEntry)
	long10 := make([]byte, 10)
	long10[0] = byte(valueKindPKEntry)
	legacy17 := make([]byte, 17)
	legacy17[0] = byte(valueKindPKEntry)

	ttlShort9 := make([]byte, 9)
	ttlShort9[0] = byte(valueKindPKEntryTTL)
	ttlShort16 := make([]byte, 16)
	ttlShort16[0] = byte(valueKindPKEntryTTL)
	ttlLong18 := make([]byte, 18)
	ttlLong18[0] = byte(valueKindPKEntryTTL)

	for _, b := range [][]byte{nil, {}, {byte(valueKindPKEntry)}, short8, long10, legacy17, ttlShort9, ttlShort16, ttlLong18} {
		_, err := DecodePKEntry(b)
		assert.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted))
	}
	// tombstone and unknown/reserved kinds
	for _, kind := range []byte{0x00, 0x03, 0x7f} {
		bad := EncodePKEntry(PKEntry{PartitionID: 2})
		bad[0] = kind
		_, err := DecodePKEntry(bad)
		assert.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted))
	}
}

// The kind byte and the fixed part are the on-disk format; pinning them keeps
// a later kind from silently shifting PartitionID or ExpireAtUs.
func TestValueGoldenBytes(t *testing.T) {
	assert.Equal(t, "00", hex.EncodeToString(EncodeTombstone()))
	assert.Equal(t, "011112131415161718",
		hex.EncodeToString(EncodePKEntry(PKEntry{
			PartitionID: 0x1112131415161718,
		})))
	assert.Equal(t, "0211121314151617180102030405060708",
		hex.EncodeToString(EncodePKEntry(PKEntry{
			PartitionID: 0x1112131415161718,
			HasExpireAt: true,
			ExpireAtUs:  0x0102030405060708,
		})))
}
