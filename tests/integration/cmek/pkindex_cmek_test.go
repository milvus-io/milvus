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

//go:build test && dynamic

package cmek

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"maps"
	"path"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/tests/integration"
)

const (
	pkindexCMEKDim       = 8
	pkindexCMEKPKField   = "pk"
	pkindexCMEKTagField  = "tag"
	pkindexCMEKVecField  = integration.FloatVecField
	pkindexCMEKIndexName = "pk_index"
)

type pkindexCMEKSuite struct {
	RawDataSuite
	fixture PropagationFixture
}

func TestPKIndexCMEK(t *testing.T) {
	suite.Run(t, new(pkindexCMEKSuite))
}

func (s *pkindexCMEKSuite) SetupSuite() {
	s.fixture.Dir = s.T().TempDir()
	s.WithMilvusConfig("MILVUS_CMEK_FIXTURE_CONTROL", s.fixture.Dir)
	s.WithMilvusConfig("streaming.pkindex.enabled", "true")
	s.WithMilvusConfig("streaming.pkindex.handover.maxBackoff", "2s")
	s.WithMilvusConfig("streaming.pkindex.manifestRefreshInterval", "2s")
	s.WithMilvusConfig("dataCoord.pkindex.compaction.l0Trigger", "2")
	s.WithMilvusConfig("dataCoord.slot.pkindexCompactionUsage", "1")
	s.WithMilvusConfig("dataCoord.taskCheckInterval", "1")
	s.WithMilvusConfig("dataCoord.taskRetryBackoffInterval", "1")
	s.WithMilvusConfig("dataCoord.taskRetryBackoffMaxInterval", "2")
	s.SetupRawData(2)
}

type pkindexTarget struct {
	dbName         string
	ezID           int64
	collectionName string
	collectionID   int64
	indexID        int64
	vchannel       string
}

func (t pkindexTarget) sstBasePath(rootPath string) string {
	return pkindex.SSTBasePath(rootPath, t.collectionID, t.indexID, t.vchannel)
}

func (t pkindexTarget) sstRelativePrefix() string {
	return path.Join(common.PKIndexPath, strconv.FormatInt(t.collectionID, 10), strconv.FormatInt(t.indexID, 10), t.vchannel, "sst")
}

// TestEndToEndAtRestEncryptionAndCompaction verifies that PKIndex SSTs in a
// CMEK-enabled database are encrypted with PKSSTENC V1 on Handover and
// Compaction, contain zero plaintext sentinel PK bytes in Object Storage,
// propagate keys to a cold DataNode via PluginContext, preserve deduplication
// semantics (duplicate Insert, Upsert, Delete) before and after Compaction, and
// recover cleanly across a StreamingNode restart.
func (s *pkindexCMEKSuite) TestEndToEndAtRestEncryptionAndCompaction() {
	defer s.fixture.Restore(s.T())
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 6*time.Minute)
	defer cancel()

	target := s.createPKIndexCollection(ctx, s.DBName, s.EZID, "enc")
	sentinel := "pkindex-secret-sentinel-" + funcutil.RandomString(12) + "-"
	pks := makeSentinelPKs(sentinel, 110)

	// Batch 1: Insert, duplicate Insert, Upsert, Delete before Handover.
	s.insertPKRows(ctx, target, pks[0:60], 1)
	s.insertPKRows(ctx, target, pks[0:20], 2)
	s.upsertPKRows(ctx, target, pks[20:30], 3)
	s.deletePKRows(ctx, target, pks[55:60])

	s.Require().Equal(int64(55), s.queryPKCount(ctx, target))
	s.Require().Equal(
		map[string]int64{pks[0]: 2, pks[19]: 2, pks[20]: 3, pks[29]: 3, pks[30]: 1},
		s.queryPKTags(ctx, target, []string{pks[0], pks[19], pks[20], pks[29], pks[30], pks[55], pks[59]}),
	)

	// Flush 1 triggers Handover of L0 SST #1.
	s.flushPKCollection(ctx, target)
	m1 := s.waitForPKManifest(ctx, target, func(m *pkindexpb.Manifest) bool {
		return m.GetVersion() >= 1 && len(m.GetSsts()) >= 1
	})
	s.inspectPKIndexSSTs(ctx, target, m1, sentinel)

	// Replace DataNodes with a fresh cold DataNode (empty EZ cache) before
	// Flush 2 so Compaction must rely on PluginContext propagation.
	coldNodeID := s.ColdDataNode(s.fixture)

	// Batch 2: More inserts + duplicate overwrites before Flush 2.
	s.insertPKRows(ctx, target, pks[60:100], 4)
	s.insertPKRows(ctx, target, pks[0:10], 5)
	s.Require().Equal(int64(95), s.queryPKCount(ctx, target))
	s.Require().Equal(
		map[string]int64{pks[0]: 5, pks[9]: 5, pks[60]: 4, pks[99]: 4},
		s.queryPKTags(ctx, target, []string{pks[0], pks[9], pks[60], pks[99]}),
	)

	// Flush 2 commits L0 SST #2 and triggers L0 -> sorted-run Compaction (l0Trigger=2).
	s.flushPKCollection(ctx, target)
	mCompacted := s.waitForPKManifest(ctx, target, hasCompactedRun)
	s.assertDataNodePKIndexCipherOps(coldNodeID, target.ezID, target.collectionID)
	s.inspectPKIndexSSTs(ctx, target, mCompacted, sentinel)

	// Verify deduplication semantics after Compaction.
	s.insertPKRows(ctx, target, pks[0:5], 6)
	s.upsertPKRows(ctx, target, pks[60:65], 7)
	s.deletePKRows(ctx, target, pks[95:100])
	s.Require().Equal(int64(90), s.queryPKCount(ctx, target))
	s.Require().Equal(
		map[string]int64{pks[0]: 6, pks[4]: 6, pks[60]: 7, pks[64]: 7},
		s.queryPKTags(ctx, target, []string{pks[0], pks[4], pks[60], pks[64], pks[95], pks[99]}),
	)

	// Write a WAL-only batch (not flushed), then restart StreamingNode and
	// verify cold encrypted recovery preserves deduplication across both
	// compacted encrypted SSTs and WAL tail.
	s.insertPKRows(ctx, target, pks[100:110], 8)
	s.Require().Equal(int64(100), s.queryPKCount(ctx, target))

	for _, sn := range s.Cluster.GetAllStreamingNodes() {
		_ = sn.Stop()
	}
	newSN := s.Cluster.AddStreamingNode()
	newSNNodeID := newSN.GetNodeID()
	s.waitUntilPKQueryable(ctx, target)

	// Duplicate inserts spanning keys that exist ONLY in the compacted encrypted
	// SST (pks[30:35] from Batch 1 and pks[70:75] from Batch 2, never rewritten
	// after Flush 2) plus WAL-tail keys (pks[100:105]).
	s.insertPKRows(ctx, target, pks[30:35], 9)
	s.insertPKRows(ctx, target, pks[70:75], 9)
	s.insertPKRows(ctx, target, pks[100:105], 9)
	s.Require().Equal(int64(100), s.queryPKCount(ctx, target), "duplicate inserts after StreamingNode restart must not inflate count")
	s.Require().Equal(
		map[string]int64{pks[30]: 9, pks[34]: 9, pks[70]: 9, pks[74]: 9, pks[100]: 9, pks[104]: 9, pks[109]: 8},
		s.queryPKTags(ctx, target, []string{pks[30], pks[34], pks[70], pks[74], pks[100], pks[104], pks[109]}),
	)
	s.assertStreamingNodeDecrypted(newSNNodeID, target.ezID, target.collectionID)
}

// TestPlaintextRegression verifies that a plaintext database with PKIndex works
// unchanged through Handover and Compaction and writes standard non-PKSSTENC SSTs.
func (s *pkindexCMEKSuite) TestPlaintextRegression() {
	defer s.fixture.Restore(s.T())
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 5*time.Minute)
	defer cancel()

	plainDB, plainEZ := s.PropagationDatabase(ctx, s.T(), false)
	s.Require().Zero(plainEZ)

	target := s.createPKIndexCollection(ctx, plainDB, 0, "plain")
	sentinel := "pkindex-plain-sentinel-" + funcutil.RandomString(12) + "-"
	pks := makeSentinelPKs(sentinel, 80)

	s.insertPKRows(ctx, target, pks[0:40], 1)
	s.insertPKRows(ctx, target, pks[0:10], 2)
	s.upsertPKRows(ctx, target, pks[10:15], 3)
	s.deletePKRows(ctx, target, pks[35:40])
	s.Require().Equal(int64(35), s.queryPKCount(ctx, target))

	s.flushPKCollection(ctx, target)
	m1 := s.waitForPKManifest(ctx, target, func(m *pkindexpb.Manifest) bool {
		return m.GetVersion() >= 1 && len(m.GetSsts()) >= 1
	})
	s.inspectPKIndexSSTs(ctx, target, m1, sentinel)

	s.insertPKRows(ctx, target, pks[40:80], 4)
	s.flushPKCollection(ctx, target)
	mCompacted := s.waitForPKManifest(ctx, target, hasCompactedRun)
	s.inspectPKIndexSSTs(ctx, target, mCompacted, sentinel)

	s.insertPKRows(ctx, target, pks[0:5], 5)
	s.Require().Equal(int64(75), s.queryPKCount(ctx, target))
	s.Require().Equal(
		map[string]int64{pks[0]: 5, pks[4]: 5, pks[10]: 3, pks[40]: 4},
		s.queryPKTags(ctx, target, []string{pks[0], pks[4], pks[10], pks[40], pks[35]}),
	)
}

// TestFailClosedHandoverAndCompaction verifies Fail-Closed behavior when key
// retrieval fails on StreamingNode Handover (no plaintext fallback, manifest
// does not advance, sibling encrypted DB remains unaffected, recovers cleanly)
// and on DataCoord Compaction dispatch (refuses dispatch to cold DataNode,
// leaves Object Storage unchanged, recovers cleanly once key is restored).
func (s *pkindexCMEKSuite) TestFailClosedHandoverAndCompaction() {
	defer s.fixture.Restore(s.T())
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 6*time.Minute)
	defer cancel()

	target := s.createPKIndexCollection(ctx, s.DBName, s.EZID, "failclosed")
	otherDB, otherEZ := s.PropagationDatabase(ctx, s.T(), true)
	s.Require().NotEqual(target.ezID, otherEZ)
	otherTarget := s.createPKIndexCollection(ctx, otherDB, otherEZ, "sibling")

	sentinel := "pkindex-failclosed-sentinel-" + funcutil.RandomString(12) + "-"
	pks := makeSentinelPKs(sentinel, 80)

	// Part A: Fail-Closed on StreamingNode Handover.
	handoverFault := KeyFaultControl{
		Role:         "streamingnode",
		EZID:         target.ezID,
		CollectionID: target.collectionID,
		Operation:    "encrypt",
		Caller:       "(*Index).upload",
	}
	s.fixture.SetFault(s.T(), handoverFault)

	s.insertPKRows(ctx, target, pks[0:40], 1)
	s.flushPKCollection(ctx, target)

	s.fixture.WaitForRetry(s.T(), handoverFault, func() {
		s.Require().Empty(s.ObjectSnapshot(ctx, target.sstRelativePrefix()),
			"key-unavailable handover must not write any SST object to Object Storage")
		m, err := s.readPKManifest(ctx, target)
		s.Require().NoError(err)
		s.Require().Nil(m, "key-unavailable handover must not advance manifest or LastAcked")
	})

	// Multi-tenant isolation: a sibling encrypted DB in the same cluster
	// completes Handover normally while target's key is unavailable.
	otherSentinel := "pkindex-sibling-sentinel-" + funcutil.RandomString(12) + "-"
	otherPKs := makeSentinelPKs(otherSentinel, 20)
	s.insertPKRows(ctx, otherTarget, otherPKs, 1)
	s.flushPKCollection(ctx, otherTarget)
	otherManifest := s.waitForPKManifest(ctx, otherTarget, func(m *pkindexpb.Manifest) bool {
		return m.GetVersion() >= 1 && len(m.GetSsts()) >= 1
	})
	s.inspectPKIndexSSTs(ctx, otherTarget, otherManifest, otherSentinel)

	// Restore key: original handover recovers automatically without new writes.
	s.fixture.Restore(s.T())
	m1 := s.waitForPKManifest(ctx, target, func(m *pkindexpb.Manifest) bool {
		return m.GetVersion() >= 1 && len(m.GetSsts()) >= 1
	})
	s.inspectPKIndexSSTs(ctx, target, m1, sentinel)

	// Part B: Fail-Closed on DataCoord Compaction dispatch to a cold DataNode.
	coldNodeID := s.ColdDataNode(s.fixture)
	compactFault := KeyFaultControl{
		Role:         "mixcoord",
		EZID:         target.ezID,
		CollectionID: target.collectionID,
		Operation:    "unsafe",
		Caller:       "(*Server).pkindexPluginContext",
	}
	s.fixture.SetFault(s.T(), compactFault)

	// Flush 2 produces L0 SST #2 (StreamingNode handover is unaffected by
	// mixcoord compactFault) and satisfies l0Trigger=2.
	s.insertPKRows(ctx, target, pks[40:80], 2)
	s.flushPKCollection(ctx, target)
	mBeforeCompact := s.waitForPKManifest(ctx, target, func(m *pkindexpb.Manifest) bool {
		return len(m.GetSsts()) >= 2
	})
	s.Require().False(hasCompactedRun(mBeforeCompact), "compaction must not have committed while key is unavailable")
	beforeSSTs := s.ObjectSnapshot(ctx, target.sstRelativePrefix())
	s.Require().NotEmpty(beforeSSTs)

	s.fixture.WaitForRetry(s.T(), compactFault, func() {
		s.fixture.AssertNotRegistered(s.T(), coldNodeID, target.ezID)
		s.Require().True(maps.Equal(beforeSSTs, s.ObjectSnapshot(ctx, target.sstRelativePrefix())),
			"blocked compaction must not create or modify any SST objects")
		m, err := s.readPKManifest(ctx, target)
		s.Require().NoError(err)
		s.Require().NotNil(m)
		s.Require().False(hasCompactedRun(m), "blocked compaction must not publish a compacted run")
	})

	// Restore key: DataCoord dispatches compaction to coldNodeID with PluginContext.
	s.fixture.Restore(s.T())
	mCompacted := s.waitForPKManifest(ctx, target, hasCompactedRun)
	s.assertDataNodePKIndexCipherOps(coldNodeID, target.ezID, target.collectionID)
	s.inspectPKIndexSSTs(ctx, target, mCompacted, sentinel)

	// Verify dedup remains accurate after compaction recovery.
	s.insertPKRows(ctx, target, pks[0:5], 3)
	s.Require().Equal(int64(80), s.queryPKCount(ctx, target))
	s.Require().Equal(
		map[string]int64{pks[0]: 3, pks[4]: 3, pks[40]: 2},
		s.queryPKTags(ctx, target, []string{pks[0], pks[4], pks[40]}),
	)
}

func makeSentinelPKs(prefix string, n int) []string {
	pks := make([]string, n)
	for i := range n {
		pks[i] = fmt.Sprintf("%s%04d", prefix, i)
	}
	return pks
}

func hasCompactedRun(m *pkindexpb.Manifest) bool {
	if m == nil || len(m.GetSsts()) == 0 {
		return false
	}
	for _, t := range m.GetSsts() {
		if t.GetSortedRunId() > 0 {
			return true
		}
	}
	return false
}

func (s *pkindexCMEKSuite) createPKIndexCollection(ctx context.Context, dbName string, ezID int64, tag string) pkindexTarget {
	collectionName := "cmek_pkindex_" + tag + "_" + funcutil.GenRandomStr()
	schema := &schemapb.CollectionSchema{
		Name: collectionName,
		Fields: []*schemapb.FieldSchema{
			{
				Name:         pkindexCMEKPKField,
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "256"},
				},
			},
			vectorSchema(pkindexCMEKVecField, schemapb.DataType_FloatVector, pkindexCMEKDim),
			{
				Name:     pkindexCMEKTagField,
				DataType: schemapb.DataType_Int64,
			},
		},
	}
	marshaledSchema, err := proto.Marshal(schema)
	s.Require().NoError(err)

	createResp, err := s.Cluster.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         marshaledSchema,
		ShardsNum:      1,
	})
	s.Require().NoError(merr.CheckRPCCall(createResp, err))
	s.T().Cleanup(func() { s.cleanupRawCollectionInDB(dbName, collectionName) })

	pkIdxResp, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		FieldName:      pkindexCMEKPKField,
		IndexName:      pkindexCMEKIndexName,
		ExtraParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.KVIndexType},
			{Key: common.IndexUniqueKey, Value: "true"},
		},
	})
	s.Require().NoError(merr.CheckRPCCall(pkIdxResp, err))
	s.WaitForIndexBuiltWithDB(ctx, dbName, collectionName, pkindexCMEKPKField)

	vecIdxResp, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		FieldName:      pkindexCMEKVecField,
		IndexName:      "_default",
		ExtraParams:    integration.ConstructIndexParam(pkindexCMEKDim, integration.IndexFaissIDMap, metric.L2),
	})
	s.Require().NoError(merr.CheckRPCCall(vecIdxResp, err))
	s.WaitForIndexBuiltWithDB(ctx, dbName, collectionName, pkindexCMEKVecField)

	loadResp, err := s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
	})
	s.Require().NoError(merr.CheckRPCCall(loadResp, err))
	s.WaitForLoadWithDB(ctx, dbName, collectionName)

	descResp, err := s.Cluster.MilvusClient.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
	})
	s.Require().NoError(merr.CheckRPCCall(descResp, err))
	s.Require().Len(descResp.GetVirtualChannelNames(), 1)

	expectedEZ := ""
	if ezID > 0 {
		expectedEZ = strconv.FormatInt(ezID, 10)
	}
	s.Require().Equal(expectedEZ, PropertyValue(descResp.GetSchema().GetProperties(), common.EncryptionEzIDKey))

	idxResp, err := s.Cluster.MilvusClient.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		FieldName:      pkindexCMEKPKField,
		IndexName:      pkindexCMEKIndexName,
	})
	s.Require().NoError(merr.CheckRPCCall(idxResp, err))
	s.Require().Len(idxResp.GetIndexDescriptions(), 1)

	return pkindexTarget{
		dbName:         dbName,
		ezID:           ezID,
		collectionName: collectionName,
		collectionID:   descResp.GetCollectionID(),
		indexID:        idxResp.GetIndexDescriptions()[0].GetIndexID(),
		vchannel:       descResp.GetVirtualChannelNames()[0],
	}
}

func (s *pkindexCMEKSuite) insertPKRows(ctx context.Context, target pkindexTarget, pks []string, tag int64) {
	resp, err := s.Cluster.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
		DbName:         target.dbName,
		CollectionName: target.collectionName,
		FieldsData: []*schemapb.FieldData{
			stringFieldData(pkindexCMEKPKField, pks),
			integration.NewFloatVectorFieldData(pkindexCMEKVecField, len(pks), pkindexCMEKDim),
			integration.NewInt64SameFieldData(pkindexCMEKTagField, len(pks), tag),
		},
		HashKeys: integration.GenerateHashKeys(len(pks)),
		NumRows:  uint32(len(pks)),
	})
	s.Require().NoError(merr.CheckRPCCall(resp, err))
	s.Require().EqualValues(len(pks), resp.GetInsertCnt())
}

func (s *pkindexCMEKSuite) upsertPKRows(ctx context.Context, target pkindexTarget, pks []string, tag int64) {
	resp, err := s.Cluster.MilvusClient.Upsert(ctx, &milvuspb.UpsertRequest{
		DbName:         target.dbName,
		CollectionName: target.collectionName,
		FieldsData: []*schemapb.FieldData{
			stringFieldData(pkindexCMEKPKField, pks),
			integration.NewFloatVectorFieldData(pkindexCMEKVecField, len(pks), pkindexCMEKDim),
			integration.NewInt64SameFieldData(pkindexCMEKTagField, len(pks), tag),
		},
		HashKeys: integration.GenerateHashKeys(len(pks)),
		NumRows:  uint32(len(pks)),
	})
	s.Require().NoError(merr.CheckRPCCall(resp, err))
	s.Require().EqualValues(len(pks), resp.GetUpsertCnt())
}

func (s *pkindexCMEKSuite) deletePKRows(ctx context.Context, target pkindexTarget, pks []string) {
	quoted := make([]string, len(pks))
	for i, pk := range pks {
		quoted[i] = strconv.Quote(pk)
	}
	resp, err := s.Cluster.MilvusClient.Delete(ctx, &milvuspb.DeleteRequest{
		DbName:         target.dbName,
		CollectionName: target.collectionName,
		Expr:           fmt.Sprintf("%s in [%s]", pkindexCMEKPKField, strings.Join(quoted, ", ")),
	})
	s.Require().NoError(merr.CheckRPCCall(resp, err))
}

func (s *pkindexCMEKSuite) flushPKCollection(ctx context.Context, target pkindexTarget) {
	flushResp, err := s.Cluster.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{
		DbName:          target.dbName,
		CollectionNames: []string{target.collectionName},
	})
	s.Require().NoError(merr.CheckRPCCall(flushResp, err))
	segIDs, has := flushResp.GetCollSegIDs()[target.collectionName]
	s.Require().True(has)
	flushTs, has := flushResp.GetCollFlushTs()[target.collectionName]
	s.Require().True(has)
	s.WaitForFlush(ctx, segIDs.GetData(), flushTs, target.dbName, target.collectionName)
}

func (s *pkindexCMEKSuite) readPKManifest(ctx context.Context, target pkindexTarget) (*pkindexpb.Manifest, error) {
	key := path.Join(s.Cluster.RootPath(), "meta", manifest.PointerKey(target.collectionID, target.indexID, target.vchannel))
	resp, err := s.Cluster.EtcdCli.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if len(resp.Kvs) == 0 {
		return nil, nil
	}
	var ptr pkindexpb.ManifestPointer
	if err := proto.Unmarshal(resp.Kvs[0].Value, &ptr); err != nil {
		return nil, err
	}
	body, err := s.Cluster.ChunkManager.Read(ctx, ptr.GetBodyKey())
	if err != nil {
		return nil, err
	}
	var m pkindexpb.Manifest
	if err := proto.Unmarshal(body, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

func (s *pkindexCMEKSuite) waitForPKManifest(ctx context.Context, target pkindexTarget, cond func(*pkindexpb.Manifest) bool) *pkindexpb.Manifest {
	var matched *pkindexpb.Manifest
	s.Require().Eventually(func() bool {
		m, err := s.readPKManifest(ctx, target)
		if err != nil || m == nil || !cond(m) {
			return false
		}
		matched = m
		return true
	}, 90*time.Second, 500*time.Millisecond, "PKIndex manifest did not satisfy condition for %s", target.collectionName)
	return matched
}

func (s *pkindexCMEKSuite) inspectPKIndexSSTs(ctx context.Context, target pkindexTarget, m *pkindexpb.Manifest, sentinelPrefix string) {
	s.Require().NotNil(m)
	s.Require().NotEmpty(m.GetSsts())

	refByKey := make(map[string]*pkindexpb.SSTRef, len(m.GetSsts()))
	for _, ref := range m.GetSsts() {
		refByKey[pkindex.SSTKey(m.GetSstBasePath(), ref.GetId())] = ref
	}

	sstPrefix := target.sstBasePath(s.Cluster.RootPath()) + "/"
	found := make(map[string][]byte)
	err := s.Cluster.ChunkManager.WalkWithPrefix(ctx, sstPrefix, true, func(obj *storage.ChunkObjectInfo) bool {
		raw, readErr := s.Cluster.ChunkManager.Read(ctx, obj.FilePath)
		s.Require().NoError(readErr, "read SST %s", obj.FilePath)
		found[obj.FilePath] = raw
		return true
	})
	s.Require().NoError(err)
	s.Require().NotEmpty(found, "expected SST objects under %s", sstPrefix)

	for expectedKey := range refByKey {
		s.Require().Contains(found, expectedKey, "manifest-referenced SST missing from Object Storage")
	}

	sentinelBytes := []byte(sentinelPrefix)
	for objKey, raw := range found {
		s.Require().NotEmpty(raw, "empty SST object %s", objKey)
		if target.ezID == 0 {
			s.Require().False(bytes.HasPrefix(raw, []byte(pkindex.SSTEnvelopeMagic)),
				"plaintext DB SST %s must not carry PKSSTENC magic", objKey)
			continue
		}

		// Encrypted DB: verify Seekable PKSSTENC V1 header, authentic EDEK,
		// FrameIndex, SeekFooter + IndexCRC32C, matching plaintext size on
		// manifest-referenced SSTs, and zero plaintext sentinel bytes.
		s.Require().GreaterOrEqual(len(raw), pkindex.SSTEnvelopeFixedHeaderSize+pkindex.SSTEnvelopeSeekFooterSize,
			"encrypted SST %s too short for Seekable V1 envelope", objKey)
		s.Require().Equal(pkindex.SSTEnvelopeMagic, string(raw[0:8]), "SST %s must start with PKSSTENC magic", objKey)
		s.Require().Equal(pkindex.SSTEnvelopeVersion, binary.BigEndian.Uint16(raw[8:10]), "unexpected PKSSTENC version in %s", objKey)
		s.Require().Equal(uint16(0), binary.BigEndian.Uint16(raw[10:12]), "unexpected PKSSTENC flags in %s", objKey)
		s.Require().Equal(target.ezID, int64(binary.BigEndian.Uint64(raw[12:20])), "unexpected ezID in %s", objKey)
		plainSize := int64(binary.BigEndian.Uint64(raw[20:28]))
		s.Require().Positive(plainSize, "non-positive PlainFileSize in %s", objKey)
		chunkSize := int64(binary.BigEndian.Uint32(raw[28:32]))
		s.Require().Equal(int64(pkindex.SSTEnvelopeChunkSize), chunkSize, "unexpected ChunkSize in %s", objKey)
		edekLen := int(binary.BigEndian.Uint16(raw[32:34]))
		s.Require().Positive(edekLen, "empty EDEK in %s", objKey)
		headerEnd := pkindex.SSTEnvelopeFixedHeaderSize + edekLen
		s.Require().GreaterOrEqual(len(raw), headerEnd+pkindex.SSTEnvelopeSeekFooterSize, "truncated EDEK in %s", objKey)

		edek := string(raw[pkindex.SSTEnvelopeFixedHeaderSize:headerEnd])
		_ = fixtureDataKey(s.T(), edek, target.ezID, target.collectionID)

		footerStart := len(raw) - pkindex.SSTEnvelopeSeekFooterSize
		footer := raw[footerStart:]
		frameIndexOffset := binary.BigEndian.Uint64(footer[0:8])
		frameCount := binary.BigEndian.Uint32(footer[8:12])
		wantFrames := uint32(1 + (plainSize-1)/chunkSize)
		s.Require().Equal(wantFrames, frameCount, "unexpected SeekFooter FrameCount in %s", objKey)
		s.Require().Equal(pkindex.SSTEnvelopeFooterVersion, binary.BigEndian.Uint16(footer[12:14]), "unexpected FooterVersion in %s", objKey)
		s.Require().Equal(uint16(0), binary.BigEndian.Uint16(footer[14:16]), "unexpected FooterFlags in %s", objKey)
		s.Require().Equal(pkindex.SSTEnvelopeFooterMagic, string(footer[20:28]), "unexpected FooterMagic in %s", objKey)
		s.Require().Equal(uint64(footerStart)-uint64(frameCount)*8, frameIndexOffset, "SeekFooter geometry mismatch in %s", objKey)
		wantCRC := crc32.Checksum(raw[frameIndexOffset:len(raw)-12], crc32.MakeTable(crc32.Castagnoli))
		s.Require().Equal(wantCRC, binary.BigEndian.Uint32(footer[16:20]), "SeekFooter IndexCRC32C mismatch in %s", objKey)
		prevOff := uint64(0)
		for i := uint32(0); i < frameCount; i++ {
			off := binary.BigEndian.Uint64(raw[frameIndexOffset+uint64(i)*8 : frameIndexOffset+uint64(i+1)*8])
			if i == 0 {
				s.Require().Equal(uint64(headerEnd), off, "FrameIndex[0] must equal headerEnd in %s", objKey)
			} else {
				s.Require().Greater(off, prevOff, "FrameIndex must be strictly increasing in %s", objKey)
			}
			prevOff = off
		}

		if ref, ok := refByKey[objKey]; ok {
			s.Require().Equal(ref.GetSize(), plainSize,
				"SSTRef.Size must record plaintext size matching header PlainFileSize for %s", objKey)
		}
		s.Require().False(bytes.Contains(raw, sentinelBytes),
			"encrypted SST %s leaked plaintext sentinel PK bytes", objKey)
	}
}

func (s *pkindexCMEKSuite) assertDataNodePKIndexCipherOps(nodeID, ezID, collectionID int64) {
	var sawRegister, sawDecrypt, sawEncrypt bool
	for _, ev := range s.fixture.Observations(s.T(), "go") {
		if ev.Role != "datanode" || ev.NodeID != nodeID || ev.EZID != ezID || ev.Outcome != "available" {
			continue
		}
		switch ev.Operation {
		case "register":
			sawRegister = true
		case "decrypt":
			if ev.CollectionID == collectionID {
				sawDecrypt = true
			}
		case "encrypt":
			if ev.CollectionID == collectionID {
				sawEncrypt = true
			}
		}
	}
	s.Require().True(sawRegister, "cold DataNode %d did not register EZ %d via PluginContext", nodeID, ezID)
	s.Require().True(sawDecrypt, "cold DataNode %d did not decrypt input SSTs for EZ %d collection %d", nodeID, ezID, collectionID)
	s.Require().True(sawEncrypt, "cold DataNode %d did not encrypt output SSTs for EZ %d collection %d", nodeID, ezID, collectionID)
}

func (s *pkindexCMEKSuite) assertStreamingNodeDecrypted(nodeID, ezID, collectionID int64) {
	var sawDecrypt bool
	for _, ev := range s.fixture.Observations(s.T(), "go") {
		if ev.Role == "streamingnode" && ev.NodeID == nodeID && ev.EZID == ezID && ev.CollectionID == collectionID &&
			ev.Operation == "decrypt" && ev.Outcome == "available" {
			for _, frame := range ev.Stack {
				if strings.Contains(frame, "internal/pkindex") {
					sawDecrypt = true
					break
				}
			}
		}
	}
	s.Require().True(sawDecrypt, "restarted StreamingNode %d did not decrypt PKIndex SSTs for EZ %d collection %d", nodeID, ezID, collectionID)
}

func (s *pkindexCMEKSuite) waitUntilPKQueryable(ctx context.Context, target pkindexTarget) {
	s.Require().Eventually(func() bool {
		resp, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
			DbName:           target.dbName,
			CollectionName:   target.collectionName,
			OutputFields:     []string{"count(*)"},
			ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
		})
		return err == nil && merr.Ok(resp.GetStatus())
	}, 60*time.Second, 500*time.Millisecond, "collection %s did not become queryable after restart", target.collectionName)
}

func (s *pkindexCMEKSuite) queryPKCount(ctx context.Context, target pkindexTarget) int64 {
	resp, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		DbName:           target.dbName,
		CollectionName:   target.collectionName,
		OutputFields:     []string{"count(*)"},
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	s.Require().NoError(merr.CheckRPCCall(resp, err))
	for _, field := range resp.GetFieldsData() {
		if field.GetFieldName() == "count(*)" {
			return field.GetScalars().GetLongData().GetData()[0]
		}
	}
	s.Require().Fail("query response carries no count(*) field")
	return 0
}

func (s *pkindexCMEKSuite) queryPKTags(ctx context.Context, target pkindexTarget, pks []string) map[string]int64 {
	quoted := make([]string, len(pks))
	for i, pk := range pks {
		quoted[i] = strconv.Quote(pk)
	}
	resp, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		DbName:           target.dbName,
		CollectionName:   target.collectionName,
		Expr:             fmt.Sprintf("%s in [%s]", pkindexCMEKPKField, strings.Join(quoted, ", ")),
		OutputFields:     []string{pkindexCMEKPKField, pkindexCMEKTagField},
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	s.Require().NoError(merr.CheckRPCCall(resp, err))

	var keys []string
	var tags []int64
	for _, field := range resp.GetFieldsData() {
		switch field.GetFieldName() {
		case pkindexCMEKPKField:
			keys = field.GetScalars().GetStringData().GetData()
		case pkindexCMEKTagField:
			tags = field.GetScalars().GetLongData().GetData()
		}
	}
	s.Require().Len(tags, len(keys))
	result := make(map[string]int64, len(keys))
	for i, k := range keys {
		result[k] = tags[i]
	}
	return result
}
