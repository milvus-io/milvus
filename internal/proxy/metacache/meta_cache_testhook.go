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

//go:build test

package metacache

import (
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type StateSnapshotForTest struct {
	Collections        map[typeutil.UniqueID]*CollectionInfo
	NameIdx            map[string]map[string]typeutil.UniqueID
	AliasInfo          map[string]map[string]string
	DBInfo             map[string]*DatabaseInfo
	PartitionCacheKeys []string
}

func (m *MetaCache) SnapshotForTest() StateSnapshotForTest {
	m.idxMu.RLock()
	defer m.idxMu.RUnlock()

	snapshot := StateSnapshotForTest{
		Collections:        make(map[typeutil.UniqueID]*CollectionInfo),
		NameIdx:            copyNestedIDMap(m.nameIdx),
		AliasInfo:          copyNestedStringMap(m.aliasInfo),
		DBInfo:             make(map[string]*DatabaseInfo, len(m.dbInfo)),
		PartitionCacheKeys: make([]string, 0),
	}
	for db, info := range m.dbInfo {
		snapshot.DBInfo[db] = info
	}
	for i := range m.shards {
		shard := &m.shards[i]
		shard.mu.RLock()
		for id, node := range shard.collections {
			snapshot.Collections[id] = node.info
		}
		for id := range shard.partitionCache {
			snapshot.PartitionCacheKeys = append(snapshot.PartitionCacheKeys, buildPartitionCacheKey(id))
		}
		shard.mu.RUnlock()
	}
	slices.Sort(snapshot.PartitionCacheKeys)
	return snapshot
}

func copyNestedIDMap(in map[string]map[string]typeutil.UniqueID) map[string]map[string]typeutil.UniqueID {
	out := make(map[string]map[string]typeutil.UniqueID, len(in))
	for db, values := range in {
		out[db] = make(map[string]typeutil.UniqueID, len(values))
		for name, id := range values {
			out[db][name] = id
		}
	}
	return out
}

func copyNestedStringMap(in map[string]map[string]string) map[string]map[string]string {
	out := make(map[string]map[string]string, len(in))
	for db, values := range in {
		out[db] = make(map[string]string, len(values))
		for name, target := range values {
			out[db][name] = target
		}
	}
	return out
}

func (m *MetaCache) SetAliasLockedForTest(database, alias, realName string) {
	m.idxMu.Lock()
	defer m.idxMu.Unlock()
	m.setAliasLocked(database, alias, realName)
}

func (m *MetaCache) GetCollectionForTest(database, collectionName string, collectionID typeutil.UniqueID) (*CollectionInfo, bool) {
	return m.getCollection(database, collectionName, collectionID)
}

func (m *MetaCache) LiveLockedForTest(collectionID typeutil.UniqueID) (*CollectionInfo, bool) {
	shard := m.shardFor(collectionID)
	shard.mu.RLock()
	defer shard.mu.RUnlock()
	return m.liveLocked(shard, collectionID)
}

func (m *MetaCache) SafeGetDBInfoForTest(database string) *DatabaseInfo {
	return m.safeGetDBInfo(database)
}

func (m *MetaCache) SeedDBInfoForTest(database string, info *DatabaseInfo) {
	m.idxMu.Lock()
	defer m.idxMu.Unlock()
	if m.dbInfo == nil {
		m.dbInfo = map[string]*DatabaseInfo{}
	}
	m.dbInfo[normalizeDBName(database)] = info
}

func (m *MetaCache) SeedCollectionForTest(db, name string, id typeutil.UniqueID, aliases ...string) *CollectionInfo {
	info := &CollectionInfo{
		CollID:  id,
		DBName:  db,
		Schema:  mustNewSchemaInfoForTest(name),
		Aliases: slices.Clone(aliases),
	}
	estBytes := estimateCollectionBytes(info)
	now := m.nowUnix()

	shard := m.shardFor(id)
	m.idxMu.Lock()
	shard.mu.Lock()
	shard.ensureInitLocked()

	if m.nameIdx == nil {
		m.nameIdx = map[string]map[string]typeutil.UniqueID{}
	}
	if m.aliasInfo == nil {
		m.aliasInfo = map[string]map[string]string{}
	}

	if prev, ok := shard.collections[id]; ok {
		delta := estBytes - prev.estBytes
		prev.info = info
		prev.estBytes = estBytes
		prev.lastAccessUnix.Store(now)
		shard.usedCollBytes += delta
		if prev.queueKind == queueSmall {
			shard.smallBytes += delta
		}
		m.totalUsedBytes.Add(delta)
	} else {
		node := &cacheNode{
			info:      info,
			estBytes:  estBytes,
			queueKind: queueSmall,
		}
		node.lastAccessUnix.Store(now)
		node.elem = shard.smallQueue.PushBack(node)
		shard.smallBytes += estBytes
		shard.collections[id] = node
		if len(shard.collections) > shard.peakCollLen {
			shard.peakCollLen = len(shard.collections)
		}
		shard.usedCollBytes += estBytes
		m.totalEntries.Add(1)
		m.totalUsedBytes.Add(estBytes)
	}

	normDB := normalizeDBName(db)
	if _, ok := m.nameIdx[normDB]; !ok {
		m.nameIdx[normDB] = map[string]typeutil.UniqueID{}
	}
	m.nameIdx[normDB][name] = id
	for _, alias := range aliases {
		m.setAliasLocked(normDB, alias, name)
	}
	shard.mu.Unlock()
	m.idxMu.Unlock()
	return info
}

func (m *MetaCache) SetCollectionAliasesForTest(collectionID typeutil.UniqueID, aliases ...string) {
	shard := m.shardFor(collectionID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if node, ok := shard.collections[collectionID]; ok && node.info != nil {
		node.info.Aliases = slices.Clone(aliases)
	}
}

func mustNewSchemaInfoForTest(name string) *SchemaInfo {
	info, err := NewSchemaInfo(newCollectionSchemaForTest(name))
	if err != nil {
		panic(err)
	}
	return info
}

func newCollectionSchemaForTest(name string) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{Name: name}
}

func (m *MetaCache) SeedPartitionCacheForTest(collectionID typeutil.UniqueID, infos []*PartitionInfo, hasPartitionKey bool) {
	parsed := parsePartitionsInfo(infos, hasPartitionKey)
	estBytes := estimatePartitionsBytes(parsed)
	now := m.nowUnix()

	shard := m.shardFor(collectionID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	shard.ensureInitLocked()
	if prev, ok := shard.partitionCache[collectionID]; ok {
		delta := estBytes - prev.estBytes
		prev.infos = parsed
		prev.estBytes = estBytes
		prev.lastAccessUnix.Store(now)
		shard.usedPartBytes += delta
		m.totalPartBytes.Add(delta)
		return
	}
	pn := &partCacheNode{
		collID:   collectionID,
		infos:    parsed,
		estBytes: estBytes,
	}
	pn.lastAccessUnix.Store(now)
	pn.elem = shard.partQueue.PushBack(pn)
	shard.partitionCache[collectionID] = pn
	if len(shard.partitionCache) > shard.peakPartLen {
		shard.peakPartLen = len(shard.partitionCache)
	}
	shard.usedPartBytes += estBytes
	m.totalPartEntries.Add(1)
	m.totalPartBytes.Add(estBytes)
}

func (m *MetaCache) DeleteCollectionForTest(collectionID typeutil.UniqueID) {
	shard := m.shardFor(collectionID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if node, ok := shard.collections[collectionID]; ok {
		if node.elem != nil {
			if node.queueKind == queueSmall {
				shard.smallQueue.Remove(node.elem)
				shard.smallBytes -= node.estBytes
			} else {
				shard.mainQueue.Remove(node.elem)
			}
			node.elem = nil
		}
		shard.usedCollBytes -= node.estBytes
		m.totalEntries.Add(-1)
		m.totalUsedBytes.Add(-node.estBytes)
		delete(shard.collections, collectionID)
	}
}

func (m *MetaCache) DeleteCollectionAndNameHintForTest(database, name string, collectionID typeutil.UniqueID) {
	shard := m.shardFor(collectionID)
	m.idxMu.Lock()
	shard.mu.Lock()
	if node, ok := shard.collections[collectionID]; ok {
		if node.elem != nil {
			if node.queueKind == queueSmall {
				shard.smallQueue.Remove(node.elem)
				shard.smallBytes -= node.estBytes
			} else {
				shard.mainQueue.Remove(node.elem)
			}
			node.elem = nil
		}
		shard.usedCollBytes -= node.estBytes
		m.totalEntries.Add(-1)
		m.totalUsedBytes.Add(-node.estBytes)
		delete(shard.collections, collectionID)
	}
	if ids, ok := m.nameIdx[normalizeDBName(database)]; ok {
		delete(ids, name)
	}
	shard.mu.Unlock()
	m.idxMu.Unlock()
}

func (m *MetaCache) DeleteNameHintForTest(database, name string) {
	m.idxMu.Lock()
	defer m.idxMu.Unlock()
	if ids, ok := m.nameIdx[normalizeDBName(database)]; ok {
		delete(ids, name)
	}
}

func (m *MetaCache) AliasTargetForTest(database, alias string) (string, bool) {
	m.idxMu.RLock()
	defer m.idxMu.RUnlock()
	if db, ok := m.aliasInfo[normalizeDBName(database)]; ok {
		target, ok := db[alias]
		return target, ok
	}
	return "", false
}

func (m *MetaCache) HasNameHintForTest(database, name string) bool {
	m.idxMu.RLock()
	defer m.idxMu.RUnlock()
	if db, ok := m.nameIdx[normalizeDBName(database)]; ok {
		_, ok := db[name]
		return ok
	}
	return false
}

func (m *MetaCache) NameHintForTest(database, name string) (typeutil.UniqueID, bool) {
	m.idxMu.RLock()
	defer m.idxMu.RUnlock()
	if db, ok := m.nameIdx[normalizeDBName(database)]; ok {
		id, ok := db[name]
		return id, ok
	}
	return 0, false
}

func (m *MetaCache) CollectionCountForTest() int {
	return int(m.totalEntries.Load())
}

func (m *MetaCache) HasPartitionCacheForTest(collectionID typeutil.UniqueID) bool {
	shard := m.shardFor(collectionID)
	shard.mu.RLock()
	defer shard.mu.RUnlock()
	_, ok := shard.partitionCache[collectionID]
	return ok
}

func (m *MetaCache) HasDBInfoForTest(database string) bool {
	m.idxMu.RLock()
	defer m.idxMu.RUnlock()
	_, ok := m.dbInfo[normalizeDBName(database)]
	return ok
}

func (m *MetaCache) SetRemoveDatabaseMidWindowHookForTest(h func()) func() {
	m.testHookRemoveDatabaseMidWindow = h
	return func() { m.testHookRemoveDatabaseMidWindow = nil }
}

func (m *MetaCache) SetBeforeSingleflightReturnHookForTest(h func()) func() {
	m.testHookBeforeSingleflightReturn = h
	return func() { m.testHookBeforeSingleflightReturn = nil }
}

func (m *MetaCache) SetInvalidateCollectionMetaMidMutationHookForTest(h func()) func() {
	m.testHookInvalidateCollectionMetaMidMutation = h
	return func() { m.testHookInvalidateCollectionMetaMidMutation = nil }
}
