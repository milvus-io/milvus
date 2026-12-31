// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package bloomfilter

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A persisted bloom filter payload can be malformed, written by a different
// implementation or corrupted in storage. UnmarshalJSON must report an error
// for such payloads so callers (storage.PrimaryKeyStats, storage.FieldStats)
// can fall back to AlwaysTrueBloomFilter. Accepting an empty/partial filter
// instead makes Test/TestLocations panic or silently drop rows.
func TestUnmarshalJSONRejectsMalformedBloomFilters(t *testing.T) {
	validBasic, err := newBasicBloomFilter(1000, 0.001).MarshalJSON()
	require.NoError(t, err)
	validBlocked, err := newBlockedBloomFilter(1000, 0.001).MarshalJSON()
	require.NoError(t, err)

	malformed := []struct {
		name   string
		bfType BFType
		data   string
	}{
		// Blocked bloom filter payloads. blobloom's Filter.UnmarshalJSON
		// returns nil for malformed blocks and leaves an empty filter behind.
		{"blocked empty object", BlockedBF, "{}"},
		{"blocked null", BlockedBF, "null"},
		{"blocked missing blocks", BlockedBF, `{"k":3}`},
		{"blocked empty blocks", BlockedBF, `{"k":3,"b":[]}`},
		{"blocked non-string block", BlockedBF, `{"k":3,"b":[123]}`},
		{"blocked invalid base64", BlockedBF, `{"k":3,"b":["!!!"]}`},
		{"blocked short block", BlockedBF, `{"k":3,"b":["AAAA"]}`},
		{"blocked payload with basic shape", BlockedBF, string(validBasic)},
		// Basic bloom filter payloads. A missing bitset is accepted by
		// bits-and-blooms with a nil *bitset.BitSet, which Test dereferences;
		// missing parameters leave a zero filter whose Test state is invalid.
		{"basic empty object", BasicBF, "{}"},
		{"basic null", BasicBF, "null"},
		{"basic missing bitset", BasicBF, `{"m":100,"k":3}`},
		{"basic null bitset", BasicBF, `{"m":100,"k":3,"b":null}`},
		{"basic empty bitset", BasicBF, `{"m":100,"k":3,"b":""}`},
		{"basic invalid bitset", BasicBF, `{"m":100,"k":3,"b":"!!!"}`},
		{"basic payload with blocked shape", BasicBF, string(validBlocked)},
	}
	for _, tc := range malformed {
		t.Run(tc.name, func(t *testing.T) {
			bf, err := UnmarshalJSON([]byte(tc.data), tc.bfType)
			require.Error(t, err, "malformed %s payload must be rejected", tc.bfType)

			// Mirror the storage callers: a rejected filter falls back to
			// AlwaysTrueBloomFilter and must keep working without panicking.
			if err != nil {
				bf = AlwaysTrueBloomFilter
			}
			require.NotPanics(t, func() {
				assert.True(t, bf.TestString("any-key"))
			})
		})
	}
}

func TestUnmarshalJSONAcceptsValidBloomFilters(t *testing.T) {
	for _, bfType := range []BFType{BasicBF, BlockedBF} {
		for _, capacity := range []uint{1, 1000} {
			bf := NewBloomFilterWithType(capacity, 0.001, bfType.String())
			bf.AddString("present-key")
			data, err := bf.MarshalJSON()
			require.NoError(t, err)

			decoded, err := UnmarshalJSON(data, bfType)
			require.NoError(t, err, "valid %s filter with capacity %d", bfType, capacity)
			assert.Equal(t, bfType, decoded.Type())
			assert.Equal(t, bf.K(), decoded.K())
			assert.Equal(t, bf.Cap(), decoded.Cap())
			assert.True(t, decoded.TestString("present-key"))
		}
	}
}
