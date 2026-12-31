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

package storage

import (
	"encoding/base64"
	"math"
	"path"
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// IsZero reports whether a signed contribution leaves every statistic unchanged.
func (m *BM25Stats) IsZero() bool {
	if m.numRow != 0 || m.numToken != 0 {
		return false
	}
	for _, shard := range m.rowsWithToken {
		for _, count := range shard {
			if count != 0 {
				return false
			}
		}
	}
	return true
}

func (m *BM25Stats) DocumentFrequency(term uint32) int64 {
	return int64(m.rowsWithToken.get(term))
}

func newBM25Map(version uint32, rows, tokens int64, size int) []byte {
	data := make([]byte, bm25StatsHeaderSize+size)
	common.Endian.PutUint32(data, version)
	common.Endian.PutUint64(data[4:], uint64(rows))
	common.Endian.PutUint64(data[12:], uint64(tokens))
	return data
}

// ValidateAppend checks the fragment itself before merging its insert counts.
// A valid base cannot hide a negative or excessive frequency in a recovered fragment.
func (m *BM25Stats) ValidateAppend(add *BM25Stats) error {
	if add.numRow < 0 || add.numToken < 0 || m.numRow > math.MaxInt64-add.numRow || m.numToken > math.MaxInt64-add.numToken {
		return merr.WrapErrDataIntegrityMsg("invalid BM25 insert counts")
	}
	for i, shard := range add.rowsWithToken {
		for term, count := range shard {
			if count < 0 || int64(count) > add.numRow || m.rowsWithToken[i][term] > math.MaxInt32-count {
				return merr.WrapErrDataIntegrityMsg("invalid BM25 document frequency for token %d", term)
			}
		}
	}
	return nil
}

// SerializeGlobalMap preserves the signed int32 segment encoding for diffs.
func (m *BM25Stats) SerializeGlobalMap() []byte {
	keys := make([]uint32, 0, m.rowsWithToken.len())
	for _, shard := range m.rowsWithToken {
		for key := range shard {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	data := newBM25Map(uint32(BM25VERSION), m.numRow, m.numToken, bm25StatsEntrySize*len(keys))
	for i, key := range keys {
		entry := data[bm25StatsHeaderSize+bm25StatsEntrySize*i:]
		common.Endian.PutUint32(entry, key)
		common.Endian.PutUint32(entry[4:], uint32(m.rowsWithToken.get(key)))
	}
	return data
}

// DecodeBM25StatsMap validates the entire file before exposing its contribution.
// Counts stay signed so compaction can use the same codec for negative diffs.
func DecodeBM25StatsMap(data []byte) (*BM25Stats, error) {
	if len(data) < bm25StatsHeaderSize || (len(data)-bm25StatsHeaderSize)%bm25StatsEntrySize != 0 || common.Endian.Uint32(data) != uint32(BM25VERSION) {
		return nil, merr.WrapErrDataIntegrityMsg("invalid BM25 map header or length")
	}
	stats := NewBM25Stats()
	stats.numRow = int64(common.Endian.Uint64(data[4:]))
	stats.numToken = int64(common.Endian.Uint64(data[12:]))
	for offset := bm25StatsHeaderSize; offset < len(data); offset += bm25StatsEntrySize {
		key := common.Endian.Uint32(data[offset:])
		shard := shardOf(key)
		if stats.rowsWithToken[shard] == nil {
			stats.rowsWithToken[shard] = make(map[uint32]int32)
		}
		if _, exists := stats.rowsWithToken[shard][key]; exists {
			return nil, merr.WrapErrDataIntegrityMsg("duplicate term in BM25 map")
		}
		stats.rowsWithToken[shard][key] = int32(common.Endian.Uint32(data[offset+4:]))
	}
	return stats, nil
}

func globalBM25FieldPath(root string, collectionID int64, vchannel string, fieldID int64) string {
	return path.Join(root, common.GlobalStatsPath, metautil.JoinIDPath(collectionID),
		base64.RawURLEncoding.EncodeToString([]byte(vchannel)), metautil.JoinIDPath(fieldID))
}

// GlobalBM25DiffPath is shared by compatible instances of this vchannel's field.
func GlobalBM25DiffPath(root string, collectionID int64, vchannel string, fieldID, fileID int64) string {
	return path.Join(globalBM25FieldPath(root, collectionID, vchannel, fieldID), metautil.JoinIDPath(fileID))
}
