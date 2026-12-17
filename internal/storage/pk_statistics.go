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
	"sync"
	"unsafe"

	"github.com/samber/lo"
	"github.com/zeebo/xxh3"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/bloomfilter"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// pkStatistics contains pk field statistic information
type PkStatistics struct {
	PkFilter bloomfilter.BloomFilterInterface //  bloom filter of pk inside a segment
	MinPK    PrimaryKey                       //	minimal pk value, shortcut for checking whether a pk is inside this segment
	MaxPK    PrimaryKey                       //  maximal pk value, same above
}

// update set pk min/max value if input value is beyond former range.
func (st *PkStatistics) UpdateMinMax(pk PrimaryKey) error {
	if st == nil {
		return merr.WrapErrServiceInternalMsg("nil pk statistics")
	}
	if st.MinPK == nil {
		st.MinPK = pk
	} else if st.MinPK.GT(pk) {
		st.MinPK = pk
	}

	if st.MaxPK == nil {
		st.MaxPK = pk
	} else if st.MaxPK.LT(pk) {
		st.MaxPK = pk
	}

	return nil
}

func (st *PkStatistics) UpdatePKRange(ids FieldData) error {
	switch pks := ids.(type) {
	case *Int64FieldData:
		buf := make([]byte, 8)
		for _, pk := range pks.Data {
			id := NewInt64PrimaryKey(pk)
			err := st.UpdateMinMax(id)
			if err != nil {
				return err
			}
			common.Endian.PutUint64(buf, uint64(pk))
			st.PkFilter.Add(buf)
		}
	case *StringFieldData:
		for _, pk := range pks.Data {
			id := NewVarCharPrimaryKey(pk)
			err := st.UpdateMinMax(id)
			if err != nil {
				return err
			}
			st.PkFilter.AddString(pk)
		}
	default:
		return merr.WrapErrServiceInternalMsg("invalid data type for primary key: %T", ids)
	}
	return nil
}

func (st *PkStatistics) pkInRange(pk PrimaryKey) bool {
	return (st.MinPK == nil || st.MinPK.LE(pk)) && (st.MaxPK == nil || st.MaxPK.GE(pk))
}

func (st *PkStatistics) PkExist(pk PrimaryKey) bool {
	if st.PkFilter == nil || !st.pkInRange(pk) {
		return false
	}

	// if in range, check bloom filter
	switch pk.Type() {
	case schemapb.DataType_Int64:
		buf := make([]byte, 8)
		int64Pk := pk.(*Int64PrimaryKey)
		common.Endian.PutUint64(buf, uint64(int64Pk.Value))
		return st.PkFilter.Test(buf)
	case schemapb.DataType_VarChar:
		varCharPk := pk.(*VarCharPrimaryKey)
		return st.PkFilter.TestString(varCharPk.Value)
	default:
		// TODO::
	}
	// no idea, just make it as false positive
	return true
}

// Locations returns a list of hash locations representing a data item.
func Locations(pk PrimaryKey, k uint, bfType bloomfilter.BFType) []uint64 {
	switch pk.Type() {
	case schemapb.DataType_Int64:
		buf := make([]byte, 8)
		int64Pk := pk.(*Int64PrimaryKey)
		common.Endian.PutUint64(buf, uint64(int64Pk.Value))
		return bloomfilter.Locations(buf, k, bfType)
	case schemapb.DataType_VarChar:
		varCharPk := pk.(*VarCharPrimaryKey)
		return bloomfilter.Locations(unsafe.Slice(unsafe.StringData(varCharPk.Value), len(varCharPk.Value)), k, bfType)
	default:
		// TODO::
	}
	return nil
}

func (st *PkStatistics) TestLocationCache(lc *LocationsCache) bool {
	if st.PkFilter == nil {
		return false
	}

	// check bf first, TestLocation just do some bitset compute, cost is cheaper
	if !st.PkFilter.TestLocations(lc.Locations(st.PkFilter.K(), st.PkFilter.Type())) {
		return false
	}

	// check pk range after
	return st.pkInRange(lc.pk)
}

func (st *PkStatistics) BatchPkExist(lc *BatchLocationsCache, hits []bool) []bool {
	if st.PkFilter == nil {
		return hits
	}

	var hashes []uint64
	var locations [][]uint64
	if kind := st.PkFilter.Type(); kind == bloomfilter.BlockedBF {
		hashes = lc.blockedHashes()
	} else {
		locations = lc.Locations(st.PkFilter.K(), kind)
	}
	for i := range hits {
		var loc []uint64
		if hashes != nil {
			loc = hashes[i : i+1]
		} else if locations != nil { // AlwaysTrueBF has no hash locations.
			loc = locations[i]
		}
		hits[i] = hits[i] || st.PkFilter.TestLocations(loc) && st.pkInRangeAt(lc, i)
	}
	return hits
}

func (st *PkStatistics) pkInRangeAt(lc *BatchLocationsCache, i int) bool {
	switch pks := lc.compactPKs.(type) {
	case *Int64PrimaryKeys:
		value := pks.values[i]
		minPK, _ := st.MinPK.(*Int64PrimaryKey)
		maxPK, _ := st.MaxPK.(*Int64PrimaryKey)
		return (st.MinPK == nil || minPK != nil && minPK.Value <= value) &&
			(st.MaxPK == nil || maxPK != nil && maxPK.Value >= value)
	case *VarcharPrimaryKeys:
		value := pks.values[i]
		minPK, _ := st.MinPK.(*VarCharPrimaryKey)
		maxPK, _ := st.MaxPK.(*VarCharPrimaryKey)
		return (st.MinPK == nil || minPK != nil && minPK.Value <= value) &&
			(st.MaxPK == nil || maxPK != nil && maxPK.Value >= value)
	default:
		return st.pkInRange(lc.pkAt(i))
	}
}

// LocationsCache is a helper struct caching pk bloom filter locations.
// Note that this helper is not concurrent safe and shall be used in same goroutine.
type LocationsCache struct {
	pk               PrimaryKey
	basicBFLocations []uint64
	blockBFLocations []uint64
}

func (lc *LocationsCache) GetPk() PrimaryKey {
	return lc.pk
}

func (lc *LocationsCache) Locations(k uint, bfType bloomfilter.BFType) []uint64 {
	switch bfType {
	case bloomfilter.BasicBF:
		if int(k) > len(lc.basicBFLocations) {
			lc.basicBFLocations = Locations(lc.pk, k, bfType)
		}
		return lc.basicBFLocations[:k]
	case bloomfilter.BlockedBF:
		// for block bf, we only need cache the hash result, which is a uint and only compute once for any k value
		if len(lc.blockBFLocations) != 1 {
			lc.blockBFLocations = Locations(lc.pk, 1, bfType)
		}
		return lc.blockBFLocations
	default:
		return nil
	}
}

func NewLocationsCache(pk PrimaryKey) *LocationsCache {
	return &LocationsCache{
		pk: pk,
	}
}

// BatchLocationsCache shares immutable keys and hash locations across concurrent
// Bloom filter checks. Callers must treat the returned slices as read-only.
type BatchLocationsCache struct {
	compactPKs PrimaryKeys
	pksOnce    sync.Once
	pks        []PrimaryKey

	hashesOnce         sync.Once
	blockHashes        []uint64
	blockLocationsOnce sync.Once
	blockLocations     [][]uint64

	mu             sync.RWMutex
	k              uint
	basicLocations [][]uint64
}

// PKs materializes boxed keys only for callers requiring the legacy representation.
func (lc *BatchLocationsCache) PKs() []PrimaryKey {
	if lc.compactPKs != nil {
		lc.pksOnce.Do(func() {
			lc.pks = make([]PrimaryKey, lc.compactPKs.Len())
			for i := range lc.pks {
				lc.pks[i] = lc.compactPKs.Get(i)
			}
		})
	}
	return lc.pks
}

func (lc *BatchLocationsCache) Size() int {
	if lc.compactPKs != nil {
		return lc.compactPKs.Len()
	}
	return len(lc.pks)
}

func (lc *BatchLocationsCache) pkAt(i int) PrimaryKey {
	if lc.compactPKs != nil {
		return lc.compactPKs.Get(i)
	}
	return lc.pks[i]
}

// keyBytes borrows string bytes or the caller's scratch buffer for one hash.
func (lc *BatchLocationsCache) keyBytes(i int, buf *[8]byte) []byte {
	var str string
	switch pks := lc.compactPKs.(type) {
	case *Int64PrimaryKeys:
		common.Endian.PutUint64(buf[:], uint64(pks.values[i]))
		return buf[:]
	case *VarcharPrimaryKeys:
		str = pks.values[i]
	default:
		switch pk := lc.pkAt(i).(type) {
		case *Int64PrimaryKey:
			common.Endian.PutUint64(buf[:], uint64(pk.Value))
			return buf[:]
		case *VarCharPrimaryKey:
			str = pk.Value
		}
	}
	return unsafe.Slice(unsafe.StringData(str), len(str))
}

// BlockedBF uses one xxh3 hash per key, independent of the filter's k.
func (lc *BatchLocationsCache) blockedHashes() []uint64 {
	lc.hashesOnce.Do(func() {
		lc.blockHashes = make([]uint64, lc.Size())
		var buf [8]byte
		for i := range lc.blockHashes {
			lc.blockHashes[i] = xxh3.Hash(lc.keyBytes(i, &buf))
		}
	})
	return lc.blockHashes
}

func (lc *BatchLocationsCache) Locations(k uint, bfType bloomfilter.BFType) [][]uint64 {
	switch bfType {
	case bloomfilter.BasicBF:
		lc.mu.RLock()
		basicLocations, cachedK := lc.basicLocations, lc.k
		lc.mu.RUnlock()
		if k > cachedK {
			lc.mu.Lock()
			if k > lc.k {
				// Replace the entire snapshot so readers can keep using the old one.
				lc.basicLocations = make([][]uint64, lc.Size())
				var buf [8]byte
				for i := range lc.basicLocations {
					lc.basicLocations[i] = bloomfilter.Locations(lc.keyBytes(i, &buf), k, bfType)
				}
				lc.k = k
			}
			basicLocations, cachedK = lc.basicLocations, lc.k
			lc.mu.Unlock()
		}
		if k == cachedK {
			return basicLocations
		}
		return lo.Map(basicLocations, func(locations []uint64, _ int) []uint64 { return locations[:k] })
	case bloomfilter.BlockedBF:
		// Only the legacy Locations API needs a slice header per key.
		lc.blockLocationsOnce.Do(func() {
			hashes := lc.blockedHashes()
			if len(hashes) > 0 {
				lc.blockLocations = make([][]uint64, len(hashes))
				for i := range hashes {
					lc.blockLocations[i] = hashes[i : i+1 : i+1]
				}
			}
		})
		return lc.blockLocations
	default:
		return nil
	}
}

func NewBatchLocationsCache(pks []PrimaryKey) *BatchLocationsCache {
	return &BatchLocationsCache{
		pks: pks,
	}
}

// NewBatchLocationsCacheFromPrimaryKeys borrows an immutable batch without boxing its keys.
func NewBatchLocationsCacheFromPrimaryKeys(pks PrimaryKeys) *BatchLocationsCache {
	return &BatchLocationsCache{compactPKs: pks}
}
