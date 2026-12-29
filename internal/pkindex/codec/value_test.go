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

func TestTombstone(t *testing.T) {
	assert.True(t, IsTombstone(EncodeTombstone()))
	assert.False(t, IsTombstone(EncodePKEntry(PKEntry{PartitionID: 2})))
	assert.False(t, IsTombstone(nil))
}

func TestDecodePKEntryInvalid(t *testing.T) {
	// empty, short, and over-long (including 17B legacy SegmentID+PartitionID) 0x01 buffers
	short8 := make([]byte, 8)
	short8[0] = byte(valueKindPKEntry)
	long10 := make([]byte, 10)
	long10[0] = byte(valueKindPKEntry)
	legacy17 := make([]byte, 17)
	legacy17[0] = byte(valueKindPKEntry)

	for _, b := range [][]byte{nil, {}, {byte(valueKindPKEntry)}, short8, long10, legacy17} {
		_, err := DecodePKEntry(b)
		assert.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted))
	}
	// unknown and reserved kinds
	for _, kind := range []byte{0x00, 0x02, 0x7f} {
		bad := EncodePKEntry(PKEntry{PartitionID: 2})
		bad[0] = kind
		_, err := DecodePKEntry(bad)
		assert.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted))
	}
}

// The kind byte and the fixed part are the on-disk format; pinning them keeps
// a later kind from silently shifting PartitionID.
func TestValueGoldenBytes(t *testing.T) {
	assert.Equal(t, "00", hex.EncodeToString(EncodeTombstone()))
	assert.Equal(t, "011112131415161718",
		hex.EncodeToString(EncodePKEntry(PKEntry{
			PartitionID: 0x1112131415161718,
		})))
}

func TestCodecVersionSupport(t *testing.T) {
	assert.Equal(t, uint32(1), CurrentVersion)
	assert.False(t, IsSupportedVersion(0), "unversioned/zero codec version must be rejected")
	assert.True(t, IsSupportedVersion(CurrentVersion))
	assert.False(t, IsSupportedVersion(CurrentVersion+1))
}
