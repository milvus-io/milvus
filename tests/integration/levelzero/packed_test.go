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

package levelzero

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	parquetfile "github.com/apache/arrow/go/v17/parquet/file"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration"
)

type PackedL0Suite struct{ integration.MiniClusterSuite }

func TestPackedL0(t *testing.T) {
	suite.Run(t, new(PackedL0Suite))
}

func (s *PackedL0Suite) SetupSuite() {
	p := paramtable.Get()
	s.WithMilvusConfig(p.DataCoordCfg.EnableAutoCompaction.Key, "false")
	s.WithMilvusConfig(p.DataCoordCfg.EnableSortCompaction.Key, "false")
	s.WithMilvusConfig(p.CommonCfg.UseLoonFFI.Key, "true")
	s.WithMilvusConfig(p.CommonCfg.EnablePackedL0Deltalog.Key, "true")
	s.MiniClusterSuite.SetupSuite()
}

func (s *PackedL0Suite) TestDeleteAndUpsert() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 5*time.Minute)
	defer cancel()
	const dim = 8
	c := s.Cluster
	client := c.MilvusClient
	name := "PackedL0_" + funcutil.GenRandomStr()
	schema, err := proto.Marshal(integration.ConstructSchema(name, dim, false))
	s.Require().NoError(err)
	status, err := client.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: name, Schema: schema, ShardsNum: 1})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	defer func() {
		status, err := client.DropCollection(ctx, &milvuspb.DropCollectionRequest{CollectionName: name})
		s.NoError(merr.CheckRPCCall(status, err))
	}()
	_, err = s.InsertAndFlush(ctx, "", name, 10, dim, &integration.PrimaryKeyConfig{
		FieldName: integration.Int64Field, FieldType: schemapb.DataType_Int64, NumChannels: 1, StartPK: 1,
	})
	s.Require().NoError(err)
	del, err := client.Delete(ctx, &milvuspb.DeleteRequest{CollectionName: name, Expr: fmt.Sprintf("%s in [1]", integration.Int64Field)})
	s.Require().NoError(merr.CheckRPCCall(del, err))
	upsert, err := client.Upsert(ctx, &milvuspb.UpsertRequest{
		CollectionName: name, NumRows: 1, FieldsData: []*schemapb.FieldData{
			integration.NewInt64FieldDataWithStart(integration.Int64Field, 1, 2),
			integration.NewFloatVectorFieldData(integration.FloatVecField, 1, dim),
		},
	})
	s.Require().NoError(merr.CheckRPCCall(upsert, err))
	flushed, err := client.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
	s.Require().NoError(merr.CheckRPCCall(flushed, err))
	s.WaitForFlush(ctx, flushed.GetFlushCollSegIDs()[name].GetData(), flushed.GetCollFlushTs()[name], "", name)

	// A coordinator restart exercises path reconstruction from compressed
	// catalog metadata. Loading the objects does not depend on the write gate.
	s.Require().NoError(c.DefaultMixCoord().Stop())
	c.AddMixCoord()
	segments, err := c.ShowSegments(name)
	s.Require().NoError(err)
	cm := c.ChunkManager
	got := map[int64]uint64{}
	for _, seg := range segments {
		if seg.GetLevel() != datapb.SegmentLevel_L0 || seg.GetState() != commonpb.SegmentState_Flushed {
			continue
		}
		s.Require().Empty(seg.GetManifestPath())
		s.Require().Len(seg.Deltalogs, 1)
		for _, file := range seg.Deltalogs[0].Binlogs {
			key := metautil.BuildDeltaLogPath(c.RootPath(), seg.CollectionID, seg.PartitionID, seg.ID, file.LogID)
			// A bounded FFI scan would also return a clean EOF for an
			// undercount. Check the complete object independently after restart.
			data, err := cm.Read(ctx, key)
			s.Require().NoError(err)
			s.Require().True(bytes.HasPrefix(data, []byte("PAR1")))
			s.Require().EqualValues(len(data), file.LogSize)
			physical, err := parquetfile.NewParquetReader(bytes.NewReader(data))
			s.Require().NoError(err)
			s.Require().Equal(file.EntriesNum, physical.NumRows())
			s.Require().NoError(physical.Close())
			s.Require().Equal(24*file.EntriesNum, file.MemorySize)
			const pkType = schemapb.DataType_Int64
			r, err := storage.NewL0DeltalogReader(ctx, pkType, key, storage.WithDeltalogReadAt(cm.ReadAt),
				storage.WithDeltalogEntries(file.EntriesNum), storage.WithStorageConfig(packed.CreateStorageConfig()))
			s.Require().NoError(err)
			err = storage.VisitDeltalog(ctx, r, pkType, func(batch *storage.DeleteBatch) error {
				for i, pk := range batch.Pks {
					id := pk.GetValue().(int64)
					s.Require().NotContains(got, id)
					got[id] = batch.Tss[i]
					s.Require().LessOrEqual(file.TimestampFrom, batch.Tss[i])
					s.Require().GreaterOrEqual(file.TimestampTo, batch.Tss[i])
				}
				return nil
			})
			s.Require().NoError(r.Close())
			s.Require().NoError(err)
		}
	}
	s.Require().Equal(map[int64]uint64{1: del.GetTimestamp(), 2: upsert.GetTimestamp()}, got)
}
