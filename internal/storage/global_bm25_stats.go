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
	"maps"
	"math"
	"math/big"
	"path"
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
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

// BM25StatsReader lets queries read selected terms without widening cached diffs.
type BM25StatsReader interface {
	NumRow() int64
	NumToken() int64
	DocumentFrequency(uint32) int64
	addFrequencies(map[uint32]int64, int64)
}

const (
	bm25MainVersion   uint32 = 1
	bm25MainEntrySize        = 4 + 8
)

func (m *BM25Stats) DocumentFrequency(term uint32) int64 {
	return int64(m.rowsWithToken.get(term))
}

func (m *BM25Stats) addFrequencies(dst map[uint32]int64, sign int64) {
	for _, shard := range m.rowsWithToken {
		for term, count := range shard {
			dst[term] += sign * int64(count)
		}
	}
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

// SerializeMain writes signed int64 counts. A partition can temporarily contain
// a negative contribution while the corresponding positive diff is still pending.
func (s *BM25StatsSum) SerializeMain() ([]byte, error) {
	if err := s.CheckCountOverflow(); err != nil {
		return nil, err
	}
	keys := make([]uint32, 0, len(s.frequencies))
	for key, df := range s.frequencies {
		if df != 0 {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	data := newBM25Map(bm25MainVersion, s.NumRow(), s.NumToken(), bm25MainEntrySize*len(keys))
	for i, key := range keys {
		entry := data[bm25StatsHeaderSize+bm25MainEntrySize*i:]
		common.Endian.PutUint32(entry, key)
		common.Endian.PutUint64(entry[4:], uint64(s.frequencies[key]))
	}
	return data, nil
}

// DecodeGlobalBM25Stats selects the in-memory layout from the file header.
func DecodeGlobalBM25Stats(data []byte) (BM25StatsReader, error) {
	if len(data) >= bm25StatsHeaderSize && common.Endian.Uint32(data) == bm25MainVersion {
		return DecodeBM25Main(data)
	}
	return DecodeBM25StatsMap(data)
}

// DecodeBM25Main returns an owned map that a compactor can update in place.
func DecodeBM25Main(data []byte) (*BM25StatsSum, error) {
	if len(data) < bm25StatsHeaderSize || (len(data)-bm25StatsHeaderSize)%bm25MainEntrySize != 0 || common.Endian.Uint32(data) != bm25MainVersion {
		return nil, merr.WrapErrDataIntegrityMsg("invalid BM25 main header or length")
	}
	s := &BM25StatsSum{frequencies: make(map[uint32]int64, (len(data)-bm25StatsHeaderSize)/bm25MainEntrySize)}
	s.rows.SetInt64(int64(common.Endian.Uint64(data[4:])))
	s.tokens.SetInt64(int64(common.Endian.Uint64(data[12:])))
	for offset := bm25StatsHeaderSize; offset < len(data); offset += bm25MainEntrySize {
		key := common.Endian.Uint32(data[offset:])
		if _, exists := s.frequencies[key]; exists {
			return nil, merr.WrapErrDataIntegrityMsg("duplicate term in BM25 main")
		}
		s.frequencies[key] = int64(common.Endian.Uint64(data[offset+4:]))
	}
	return s, nil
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

// GlobalBM25MainPrefix contains only this generation's channel and partition mains.
func GlobalBM25MainPrefix(root string, collectionID int64, vchannel string, fieldID, globalID int64) string {
	return path.Join(globalBM25FieldPath(root, collectionID, vchannel, fieldID), metautil.JoinIDPath(globalID)) + "/"
}

// GlobalBM25MainPath resolves a channel or partition baseline owned by one instance.
func GlobalBM25MainPath(root string, collectionID int64, vchannel string, fieldID, globalID, fileID int64) string {
	return GlobalBM25MainPrefix(root, collectionID, vchannel, fieldID, globalID) + metautil.JoinIDPath(fileID)
}

// BM25StatsSum holds channel and partition mains and query aggregates.
// Its zero value accumulates signed contributions in any order.
type BM25StatsSum struct {
	rows, tokens big.Int
	frequencies  map[uint32]int64
}

func (s *BM25StatsSum) NumRow() int64                       { return s.rows.Int64() }
func (s *BM25StatsSum) NumToken() int64                     { return s.tokens.Int64() }
func (s *BM25StatsSum) DocumentFrequency(term uint32) int64 { return s.frequencies[term] }

func (s *BM25StatsSum) addFrequencies(dst map[uint32]int64, sign int64) {
	for term, count := range s.frequencies {
		if next := dst[term] + sign*count; next != 0 {
			dst[term] = next
		} else {
			delete(dst, term)
		}
	}
}

func (s *BM25StatsSum) BuildIDF(tf []byte) []byte {
	return buildBM25IDF(tf, s.NumRow(), s.DocumentFrequency)
}

func (s *BM25StatsSum) GetAvgdl() float64 {
	return bm25Avgdl(s.NumRow(), s.NumToken())
}

// AccumulateRow applies one stored BM25 sparse row, including an empty document.
func (s *BM25StatsSum) AccumulateRow(row []byte, subtract bool) error {
	if len(row)%8 != 0 {
		return merr.WrapErrDataIntegrityMsg("BM25 compaction row has malformed sparse bytes")
	}
	sign := int64(1)
	if subtract {
		sign = -1
	}
	s.rows.Add(&s.rows, big.NewInt(sign))
	if s.frequencies == nil {
		s.frequencies = make(map[uint32]int64)
	}
	for i := range typeutil.SparseFloatRowElementCount(row) {
		term := typeutil.SparseFloatRowIndexAt(row, i)
		if count := s.frequencies[term] + sign; count == 0 {
			delete(s.frequencies, term)
		} else {
			s.frequencies[term] = count
		}
		tf := big.NewInt(int64(typeutil.SparseFloatRowValueAt(row, i)))
		if subtract {
			s.tokens.Sub(&s.tokens, tf)
		} else {
			s.tokens.Add(&s.tokens, tf)
		}
	}
	return nil
}

// NewBM25QuerySum uses the result map itself to deduplicate terms across query rows.
func NewBM25QuerySum(terms []uint32) *BM25StatsSum {
	s := &BM25StatsSum{frequencies: make(map[uint32]int64)}
	for _, term := range terms {
		s.frequencies[term] = 0
	}
	return s
}

// AccumulateSelected keeps the corpus totals and reads only the requested terms.
func (s *BM25StatsSum) AccumulateSelected(stats BM25StatsReader, subtract bool) {
	sign := s.accumulateCounts(stats, subtract)
	for term := range s.frequencies {
		s.frequencies[term] += sign * stats.DocumentFrequency(term)
	}
}

func (s *BM25StatsSum) accumulateCounts(stats BM25StatsReader, subtract bool) int64 {
	var rows, tokens big.Int
	rows.SetInt64(stats.NumRow())
	tokens.SetInt64(stats.NumToken())
	sign := int64(1)
	if subtract {
		rows.Neg(&rows)
		tokens.Neg(&tokens)
		sign = -1
	}
	s.rows.Add(&s.rows, &rows)
	s.tokens.Add(&s.tokens, &tokens)
	return sign
}

func (s *BM25StatsSum) Accumulate(stats BM25StatsReader, subtract bool) {
	sign := s.accumulateCounts(stats, subtract)
	if s.frequencies == nil {
		s.frequencies = make(map[uint32]int64)
	}
	previous := len(s.frequencies)
	stats.addFrequencies(s.frequencies, sign)
	if subtract && previous > 1024 && len(s.frequencies)*2 < previous {
		// Reclaim the old vocabulary after releasing a large set of legacy segments.
		compacted := make(map[uint32]int64, len(s.frequencies))
		maps.Copy(compacted, s.frequencies)
		s.frequencies = compacted
	}
}

// ValidateChange checks the affected legacy terms before publishing a new member set.
func (s *BM25StatsSum) ValidateChange(delta *BM25StatsSum, subtract bool) error {
	if err := delta.ValidateSnapshot(); err != nil {
		return err
	}
	var totals BM25StatsSum
	totals.accumulateCounts(s, false)
	sign := totals.accumulateCounts(delta, subtract)
	if err := totals.ValidateSnapshot(); err != nil {
		return err
	}
	rows := totals.NumRow()
	for term, df := range delta.frequencies {
		count := s.frequencies[term] + sign*df
		if count < 0 || count > rows {
			return merr.WrapErrDataIntegrityMsg("invalid BM25 document frequency for token %d", term)
		}
	}
	return nil
}

// CheckCountOverflow allows signed totals until all contributions are combined.
func (s *BM25StatsSum) CheckCountOverflow() error {
	if !s.rows.IsInt64() || !s.tokens.IsInt64() {
		return merr.WrapErrDataIntegrityMsg("BM25 aggregate count overflow")
	}
	return nil
}

// NormalizeForQuery bounds the final, request-local counts. During recovery a
// new main can temporarily overlap a deletion diff that it already includes.
func (s *BM25StatsSum) NormalizeForQuery() (adjusted bool, err error) {
	if err := s.CheckCountOverflow(); err != nil {
		return false, err
	}
	if s.rows.Sign() < 0 {
		s.rows.SetInt64(0)
		adjusted = true
	}
	if s.tokens.Sign() < 0 {
		s.tokens.SetInt64(0)
		adjusted = true
	}
	rows := s.NumRow()
	for term, df := range s.frequencies {
		// Both the matching and non-matching document counts must be nonnegative.
		if df < 0 || df > rows {
			s.frequencies[term] = min(max(df, 0), rows)
			adjusted = true
		}
	}
	return adjusted, nil
}

// ValidateSnapshot strictly checks a snapshot without changing its counts.
func (s *BM25StatsSum) ValidateSnapshot() error {
	_, err := s.finish(nil, true)
	return err
}

// SegmentStats materializes one segment for the legacy cache.
func (s *BM25StatsSum) SegmentStats() (*BM25Stats, error) {
	return s.finish(NewBM25Stats(), true)
}

// SignedStats materializes a signed segment compaction diff.
func (s *BM25StatsSum) SignedStats() (*BM25Stats, error) {
	return s.finish(NewBM25Stats(), false)
}

func (s *BM25StatsSum) finish(result *BM25Stats, snapshot bool) (*BM25Stats, error) {
	if err := s.CheckCountOverflow(); err != nil {
		return nil, err
	}
	rows, tokens := s.NumRow(), s.NumToken()
	// Only an explicit segment or diff output narrows document frequencies.
	minDF, maxDF := int64(math.MinInt64), int64(math.MaxInt64)
	if result != nil {
		minDF, maxDF = math.MinInt32, math.MaxInt32
		result.numRow, result.numToken = rows, tokens
	}
	if snapshot {
		if rows < 0 || tokens < 0 {
			return nil, merr.WrapErrDataIntegrityMsg("negative BM25 aggregate counts")
		}
		minDF, maxDF = 0, min(maxDF, rows)
	}
	for term, count := range s.frequencies {
		if count < minDF || count > maxDF {
			return nil, merr.WrapErrDataIntegrityMsg("invalid BM25 document frequency for token %d", term)
		}
		if result != nil && count != 0 {
			result.rowsWithToken.add(term, int32(count))
		}
	}
	return result, nil
}
