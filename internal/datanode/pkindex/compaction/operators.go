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

package compaction

import "github.com/milvus-io/milvus/internal/pkindex/codec"

// dropPartitionOperator converts live entries belonging to a dropped partition
// into tombstones (0x00). On non-bottommost compaction, Merge keeps the
// tombstone so older versions in deeper SSTs cannot be resurrected; on
// bottommost compaction (dropTombstones=true), Merge physically drops it.
type dropPartitionOperator struct {
	dropped   map[int64]struct{}
	tombstone []byte
}

func newDropPartitionOperator(partitionIDs []int64) *dropPartitionOperator {
	dropped := make(map[int64]struct{}, len(partitionIDs))
	for _, pid := range partitionIDs {
		dropped[pid] = struct{}{}
	}
	return &dropPartitionOperator{
		dropped:   dropped,
		tombstone: codec.EncodeTombstone(),
	}
}

func (op *dropPartitionOperator) Apply(_ []byte, value []byte) ([]byte, bool, error) {
	if codec.IsTombstone(value) {
		return value, true, nil
	}
	entry, err := codec.DecodePKEntry(value)
	if err != nil {
		return nil, false, err
	}
	if _, ok := op.dropped[entry.PartitionID]; ok {
		return op.tombstone, true, nil
	}
	return value, true, nil
}

// ttlPurgeOperator converts live entries whose expiration timestamp is at or
// before expireBeforeUs into tombstones (0x00). Non-TTL entries (9B 0x01,
// including ttl_field IS NULL rows) have HasExpireAt == false and pass through
// untouched. On non-bottommost compaction, Merge keeps the tombstone to mask
// deeper older versions; on bottommost compaction, Merge physically drops it.
type ttlPurgeOperator struct {
	expireBeforeUs int64
	tombstone      []byte
}

func newTTLPurgeOperator(expireBeforeUs int64) *ttlPurgeOperator {
	return &ttlPurgeOperator{
		expireBeforeUs: expireBeforeUs,
		tombstone:      codec.EncodeTombstone(),
	}
}

func (op *ttlPurgeOperator) Apply(_ []byte, value []byte) ([]byte, bool, error) {
	if codec.IsTombstone(value) {
		return value, true, nil
	}
	entry, err := codec.DecodePKEntry(value)
	if err != nil {
		return nil, false, err
	}
	if entry.IsExpired(op.expireBeforeUs) {
		return op.tombstone, true, nil
	}
	return value, true, nil
}
