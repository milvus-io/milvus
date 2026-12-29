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

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration"
)

// Exercise DC publication and reload without depending on a new SN writer.
// Only the test collection's second L0 is re-encoded while compaction is paused.
func (s *CompactionSuite) TestL0CompactionMixedExplicitDeletes() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 8*time.Minute)
	defer cancel()
	c := s.Cluster
	client := c.MilvusClient
	dc := &paramtable.Get().DataCoordCfg
	defer c.MustModifyMilvusConfig(map[string]string{
		dc.LevelZeroCompactionTriggerDeltalogMinNum.Key: "2",
		dc.SingleCompactionRatioThreshold.Key:           "1.0",
	})()
	const dim = 16
	name := "MixedL0_" + funcutil.GenRandomStr()
	schema := integration.ConstructSchemaOfVecDataType(name, dim, false, schemapb.DataType_FloatVector)
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "generation", DataType: schemapb.DataType_Int64})
	raw, err := proto.Marshal(schema)
	s.Require().NoError(err)
	status, err := client.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: name, Schema: raw, ShardsNum: 1, ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	defer func() {
		status, err := client.DropCollection(ctx, &milvuspb.DropCollectionRequest{CollectionName: name})
		s.NoError(merr.CheckRPCCall(status, err))
	}()
	flush := func() {
		res, err := client.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
		s.Require().NoError(merr.CheckRPCCall(res, err))
		s.WaitForFlush(ctx, res.GetFlushCollSegIDs()[name].GetData(), res.GetCollFlushTs()[name], "", name)
	}
	insert := func(start int64, count int, generation int64) {
		ins, err := client.Insert(ctx, &milvuspb.InsertRequest{
			CollectionName: name, NumRows: uint32(count), FieldsData: []*schemapb.FieldData{
				integration.NewInt64FieldDataWithStart(integration.Int64Field, count, start),
				integration.NewFloatVectorFieldData(integration.FloatVecField, count, dim),
				integration.NewInt64SameFieldData("generation", count, generation),
			},
		})
		s.Require().NoError(merr.CheckRPCCall(ins, err))
		flush()
	}
	insert(0, 3000, 0)
	status, err = client.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: name, FieldName: integration.FloatVecField, IndexName: "vec",
		ExtraParams: integration.ConstructIndexParam(dim, "FLAT", "L2"),
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.WaitForIndexBuilt(ctx, name, integration.FloatVecField)
	load := func() {
		status, err := client.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})
		s.Require().NoError(merr.CheckRPCCall(status, err))
		s.WaitForLoad(ctx, name)
	}
	load()
	func() {
		defer c.MustModifyMilvusConfig(map[string]string{dc.EnableAutoCompaction.Key: "false"})()
		for _, key := range []int{42, 43} {
			del, err := client.Delete(ctx, &milvuspb.DeleteRequest{
				CollectionName: name, Expr: fmt.Sprintf("%s in [%d]", integration.Int64Field, key),
			})
			s.Require().NoError(merr.CheckRPCCall(del, err))
			s.Require().EqualValues(1, del.GetDeleteCnt())
			flush()
		}
		var inputs []*datapb.SegmentInfo
		s.Require().Eventually(func() bool {
			segments, err := c.ShowSegments(name)
			if err != nil {
				return false
			}
			inputs = inputs[:0]
			for _, segment := range segments {
				if segment.GetLevel() == datapb.SegmentLevel_L0 && segment.GetState() == commonpb.SegmentState_Flushed {
					inputs = append(inputs, segment)
				}
			}
			return len(inputs) == 2
		}, time.Minute, time.Second)
		s.repackTestL0(ctx, inputs[1])
		insert(43, 1, 1)
	}()
	s.Require().Eventually(func() bool {
		segments, err := c.ShowSegments(name)
		if err != nil {
			return false
		}
		for _, segment := range segments {
			if segment.GetLevel() != datapb.SegmentLevel_L1 || segment.GetState() != commonpb.SegmentState_Flushed ||
				segment.GetNumOfRows() != 3000 || segment.GetStats().GetDeleteNumRows() != 2 {
				continue
			}
			files, err := packed.GetDeltaLogsFromManifestWithExtfs(segment.GetManifestPath(),
				packed.CreateStorageConfig(), packed.ExternalSpecContext{})
			if err == nil && len(files) == 1 && len(files[0].Binlogs) == 1 && files[0].Binlogs[0].GetEntriesNum() == 2 {
				return true
			}
		}
		return false
	}, 3*time.Minute, time.Second, "both L0 inputs must reach one manifest-managed delta")
	status, err = client.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	load()
	for _, check := range []struct {
		expr  string
		count int64
	}{
		{fmt.Sprintf("%s in [42, 43] && generation == 0", integration.Int64Field), 0},
		{fmt.Sprintf("%s == 43 && generation == 1", integration.Int64Field), 1},
		{"", 2999},
	} {
		res, err := client.Query(ctx, &milvuspb.QueryRequest{
			CollectionName: name, Expr: check.expr, OutputFields: []string{"count(*)"}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
		})
		s.Require().NoError(merr.CheckRPCCall(res, err))
		s.Require().Equal(check.count, res.GetFieldsData()[0].GetScalars().GetLongData().GetData()[0], "expression %s", check.expr)
	}
}

func (s *CompactionSuite) repackTestL0(ctx context.Context, segment *datapb.SegmentInfo) {
	s.Require().Empty(segment.GetManifestPath())
	s.Require().Len(segment.GetDeltalogs(), 1)
	s.Require().Len(segment.Deltalogs[0].Binlogs, 1)
	file := segment.Deltalogs[0].Binlogs[0]
	cm := s.Cluster.ChunkManager
	key := metautil.BuildDeltaLogPath(cm.RootPath(), segment.CollectionID, segment.PartitionID, segment.ID, file.LogID)
	header, err := cm.ReadAt(ctx, key, 0, 4)
	s.Require().NoError(err)
	s.Require().Equal(uint32(storage.MagicNumber), common.Endian.Uint32(header))
	const pk = schemapb.DataType_Int64
	r, err := storage.NewDeltalogReader(ctx, pk, []string{key}, storage.WithDownloader(cm.MultiRead))
	s.Require().NoError(err)
	defer r.Close()
	rec, err := r.Next()
	s.Require().NoError(err)
	s.Require().Equal(1, rec.Len())
	w, err := storage.NewDeltalogWriter(ctx, segment.CollectionID, segment.PartitionID, segment.ID, file.LogID,
		pk, key, storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(packed.CreateStorageConfig()))
	s.Require().NoError(err)
	s.Require().NoError(w.Write(rec))
	s.Require().NoError(w.Close())
	header, err = cm.ReadAt(ctx, key, 0, 4)
	s.Require().NoError(err)
	s.Require().Equal("PAR1", string(header))
}
