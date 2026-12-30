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

package cmek

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"maps"
	"path"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	wpconfig "github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/meta"
	wppb "github.com/zilliztech/woodpecker/proto"
	wpstorage "github.com/zilliztech/woodpecker/server/storage"
	"github.com/zilliztech/woodpecker/server/storage/disk"
	wplog "github.com/zilliztech/woodpecker/woodpecker/log"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/tests/integration"
)

type walAtRestSuite struct {
	RawDataSuite
	fixture PropagationFixture
	dir     string
}

func TestWoodpeckerAtRest(t *testing.T) {
	suite.Run(t, new(walAtRestSuite))
}

func (s *walAtRestSuite) SetupSuite() {
	s.fixture.Dir = s.T().TempDir()
	s.dir = s.T().TempDir()
	s.WithMilvusConfig("MILVUS_CMEK_FIXTURE_CONTROL", s.fixture.Dir)
	s.WithMilvusConfig("mq.type", "woodpecker")
	// The MiniCluster processes and the independent disk reader share this directory.
	s.WithMilvusConfig("woodpecker.storage.type", "local")
	s.WithMilvusConfig("woodpecker.storage.forceLocalStorage", "true")
	s.WithMilvusConfig("woodpecker.storage.rootPath", s.dir)
	s.SetupRawData(2)
}

func (s *walAtRestSuite) TestDML() {
	db, ez := s.DBName, s.EZID
	defer func() { s.DBName, s.EZID = db, ez }()
	s.Run("encrypted", s.checkWAL)
	s.Run("plaintext", func() {
		s.DBName, s.EZID = s.PropagationDatabase(s.Cluster.GetContext(), s.T(), false)
		s.checkWAL()
	})
}

type walRow struct {
	pk, value string
	vector    []float32
}

func (r walRow) fields() []*schemapb.FieldData {
	return []*schemapb.FieldData{
		stringFieldData(FixturePrimaryKey, []string{r.pk}),
		stringFieldData("payload", []string{r.value}),
		testutils.NewFloatVectorFieldDataWithValue("embedding", r.vector, len(r.vector)),
	}
}

func (s *walAtRestSuite) checkWAL() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 3*time.Minute)
	defer cancel()
	defer s.fixture.Restore(s.T())
	varchar := []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "128"}}
	target := s.PrepareRawDataCollection(ctx, RawDataCampaign{
		name: "wal", shardsNum: 1,
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{Name: FixturePrimaryKey, IsPrimaryKey: true, DataType: schemapb.DataType_VarChar, TypeParams: varchar},
			{Name: "payload", DataType: schemapb.DataType_VarChar, TypeParams: varchar},
			vectorSchema("embedding", schemapb.DataType_FloatVector, RawDataDim),
		}},
	})
	collection := target.GetCollectionName()
	s.Require().Len(target.GetVirtualChannelNames(), 1)
	tag := "cmek-wal-" + funcutil.RandomString(24)
	insert := walRow{"stored-pk-" + tag, "insert-secret-" + tag, []float32{11, 12, 13, 14, 15, 16, 17, 18}}
	upsert := walRow{insert.pk, "upsert-secret-" + tag, []float32{21, 22, 23, 24, 25, 26, 27, 28}}
	deleted := "deleted-pk-" + tag
	blocked := walRow{"unavailable-pk-" + tag, "unavailable-secret-" + tag, []float32{31, 32, 33, 34, 35, 36, 37, 38}}
	write := func(op string, row walRow) error {
		var result *milvuspb.MutationResult
		var err error
		switch op {
		case "insert":
			result, err = s.Cluster.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
				DbName: s.DBName, CollectionName: collection, FieldsData: row.fields(),
				HashKeys: integration.GenerateHashKeys(1), NumRows: 1,
			})
		case "delete":
			result, err = s.Cluster.MilvusClient.Delete(ctx, &milvuspb.DeleteRequest{
				DbName: s.DBName, CollectionName: collection, Expr: fmt.Sprintf("%s in [%q]", FixturePrimaryKey, row.pk),
			})
		case "upsert":
			result, err = s.Cluster.MilvusClient.Upsert(ctx, &milvuspb.UpsertRequest{
				DbName: s.DBName, CollectionName: collection, FieldsData: row.fields(),
				HashKeys: integration.GenerateHashKeys(1), NumRows: 1,
			})
		}
		return merr.CheckRPCCall(result, err)
	}

	s.Require().NoError(write("insert", insert))
	s.Require().NoError(write("delete", walRow{pk: deleted}))
	if s.EZID != 0 {
		fault := KeyFaultControl{Role: "*", EZID: s.EZID, CollectionID: target.GetCollectionID(), Operation: "encrypt"}
		s.fixture.SetFault(s.T(), fault)
		for _, op := range []string{"insert", "delete", "upsert"} {
			before := len(s.fixture.FaultHits(s.T(), fault))
			s.Require().Error(write(op, blocked), op)
			s.Require().Greater(len(s.fixture.FaultHits(s.T(), fault)), before, "key fault not reached for %s", op)
		}
		s.fixture.Restore(s.T())
	}
	s.Require().NoError(write("upsert", upsert))
	flush, err := s.Cluster.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{DbName: s.DBName, CollectionNames: []string{collection}})
	s.Require().NoError(merr.CheckRPCCall(flush, err))
	// Flush waits for consumption on every collection VChannel. The response
	// has no timestamp. This new collection has exactly one manual flush.
	vchannel := target.GetVirtualChannelNames()[0]
	var inserts, upserts []walRow
	var deletes, effects []string
	var sawFlush bool
	s.readWoodpecker(ctx, funcutil.ToPhysicalChannel(vchannel), func(raw *wplog.LogMessage) {
		// Use only envelope properties for routing. Payload() would decrypt.
		envelope := message.NewImmutableMesasge(nil, nil, raw.Properties)
		kind := envelope.MessageType()
		if envelope.VChannel() != vchannel || (!kind.IsDMLMessageType() && kind != message.MessageTypeManualFlush) {
			return
		}
		s.Require().False(sawFlush, "unexpected record after the flush barrier")
		// In frame v1, a plaintext protobuf header and a big-endian header
		// length follow the body. Only the body participates in encryption.
		s.Require().Equal("1", raw.Properties["_bf"])
		s.Require().NotContains(raw.Properties, "_h")
		end := len(raw.Payload) - 4
		s.Require().GreaterOrEqual(end, 0)
		start := end - int(binary.BigEndian.Uint32(raw.Payload[end:]))
		s.Require().GreaterOrEqual(start, 0)
		header := raw.Payload[start:end]
		if kind == message.MessageTypeManualFlush {
			var h message.ManualFlushMessageHeader
			s.Require().NoError(proto.Unmarshal(header, &h))
			s.Require().Equal(target.GetCollectionID(), h.GetCollectionId())
			sawFlush = true
			return
		}
		s.Require().NotContains(string(header), tag)
		plain := s.walBody(raw, raw.Payload[:start], target.GetCollectionID(), tag)
		switch kind {
		case message.MessageTypeInsert:
			var h messagespb.InsertMessageHeaderV2
			s.Require().NoError(proto.Unmarshal(header, &h))
			s.Require().Equal(target.GetCollectionID(), h.GetCollectionId())
			var body messagespb.InsertMessageBody
			s.Require().NoError(proto.Unmarshal(plain, &body))
			inserts = append(inserts, s.decodeWALRow(body.GetRows()))
		case message.MessageTypeDelete:
			var body message.DeleteRequest
			s.Require().NoError(proto.Unmarshal(plain, &body))
			s.Require().Equal(target.GetCollectionID(), body.GetCollectionID())
			s.Require().Equal(int64(1), body.GetNumRows())
			keys := body.GetPrimaryKeys().GetStrId().GetData()
			s.Require().Len(keys, 1)
			deletes = append(deletes, keys[0])
		case message.MessageTypeUpsert:
			var h messagespb.UpsertMessageHeader
			s.Require().NoError(proto.Unmarshal(header, &h))
			s.Require().Equal(target.GetCollectionID(), h.GetCollectionId())
			s.Require().Equal(uint64(1), h.GetDeleteRows())
			var body messagespb.UpsertMessageBody
			s.Require().NoError(proto.Unmarshal(plain, &body))
			upserts = append(upserts, s.decodeWALRow(body.GetRows()))
			s.Require().Len(body.GetDeleteEffects(), 1)
			effect := body.GetDeleteEffects()[0]
			keys := effect.GetPrimaryKeys()
			if effect.GetAllInsertedKeys() != nil {
				keys = body.GetRows().GetPrimaryKeys()
			}
			s.Require().Len(keys.GetStrId().GetData(), 1)
			effects = append(effects, keys.GetStrId().GetData()[0])
		default:
			s.T().Fatalf("uninspected WAL DML type %s", kind)
		}
	})
	s.Require().True(sawFlush, "incomplete physical WAL scan for %s", vchannel)
	s.Require().Equal([]walRow{insert}, inserts)
	s.Require().Equal([]string{deleted}, deletes)
	s.Require().Equal([]walRow{upsert}, upserts)
	s.Require().Equal([]string{upsert.pk}, effects)
}

func (s *walAtRestSuite) decodeWALRow(rows *messagespb.InsertRows) walRow {
	keys := rows.GetPrimaryKeys().GetStrId().GetData()
	s.Require().Len(keys, 1)
	fields := fieldDataByName(rows.GetColumns())
	values := fields["payload"].GetScalars().GetStringData().GetData()
	s.Require().Len(values, 1)
	return walRow{keys[0], values[0], fields["embedding"].GetVectors().GetFloatVector().GetData()}
}

func (s *walAtRestSuite) walBody(raw *wplog.LogMessage, payload []byte, collectionID int64, marker string) []byte {
	encoded, encrypted := raw.Properties["_ch"]
	s.Require().Equal(s.EZID != 0, encrypted)
	if !encrypted {
		s.Require().Contains(string(payload), marker)
		return payload
	}
	s.Require().NotContains(string(payload), marker)
	for _, value := range raw.Properties {
		s.Require().NotContains(value, marker)
		if decoded, err := base64.StdEncoding.DecodeString(value); err == nil {
			s.Require().False(bytes.Contains(decoded, []byte(marker)), "user data leaked into WAL metadata")
		}
	}
	var header messagespb.CipherHeader
	s.Require().NoError(message.DecodeProto(encoded, &header))
	s.Require().Equal(s.EZID, header.GetEzId())
	s.Require().Equal(collectionID, header.GetCollectionId())
	key := fixtureDataKey(s.T(), string(header.GetSafeKey()), s.EZID, collectionID)
	s.Require().Equal(int64(len(payload)), header.GetPayloadBytes())
	plain := make([]byte, len(payload))
	for i, b := range payload {
		plain[i] = b ^ key[i%len(key)]
	}
	s.Require().Contains(string(plain), marker)
	return plain
}

// Read persisted blocks through Woodpecker's disk codec, independently of the
// writer's cache and Milvus's scanner, transaction assembly and decryption.
func (s *walAtRestSuite) readWoodpecker(ctx context.Context, channel string, visit func(*wplog.LogMessage)) {
	cfg, err := wpconfig.NewConfiguration()
	s.Require().NoError(err)
	cfg.Etcd.RootPath = s.Cluster.RootPath()
	cfg.Woodpecker.Meta.Prefix = paramtable.Get().WoodpeckerCfg.MetaPrefix.GetValue()
	cfg.Woodpecker.Storage.Type = "local"
	cfg.Woodpecker.Storage.RootPath = s.dir
	provider := meta.NewMetadataProvider(ctx, s.Cluster.EtcdCli, cfg)
	defer func() { s.NoError(provider.Close()) }()
	log, err := provider.GetLogMeta(ctx, channel)
	s.Require().NoError(err)
	segments, err := provider.GetAllSegmentMetadata(ctx, channel)
	s.Require().NoError(err)
	s.Require().NotEmpty(segments)
	base := path.Join(s.dir, s.Cluster.RootPath(), common.WoodpeckerRootPath)
	for _, id := range slices.Sorted(maps.Keys(segments)) {
		reader, err := disk.NewLocalFileReaderAdv(ctx, base, log.Metadata.GetLogId(), id, cfg)
		s.Require().NoError(err)
		func() {
			defer func() { s.NoError(reader.Close(ctx)) }()
			last, err := reader.GetLastEntryID(ctx)
			s.Require().NoError(err)
			var state *wppb.LastReadState
			for next := int64(0); next <= last; {
				batch, err := reader.ReadNextBatchAdv(ctx, wpstorage.ReaderOpt{StartEntryID: next}, state)
				s.Require().NoError(err)
				s.Require().NotEmpty(batch.GetEntries())
				for _, entry := range batch.GetEntries() {
					s.Require().Equal(next, entry.GetEntryId())
					raw, err := wplog.UnmarshalMessage(entry.GetValues())
					s.Require().NoError(err)
					visit(raw)
					next++
				}
				state = batch.GetLastReadState()
			}
		}()
	}
}
