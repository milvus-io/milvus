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

package gc

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	broker2 "github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func Test_garbageCollector_basic(t *testing.T) {
	bucketName := `datacoord-ut` + strings.ToLower(funcutil.RandomString(8))
	rootPath := `gc` + funcutil.RandomString(8)
	// TODO change to Params
	cli, _, _, _, _, err := initUtOSSEnv(bucketName, rootPath, 0)
	require.NoError(t, err)

	mt, dm, err := newMemoryMetaWithSnapshot(t)
	assert.NoError(t, err)

	t.Run("normal gc", func(t *testing.T) {
		gc := NewTestGarbageCollector(mt, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
			Cli:              cli,
			Enabled:          true,
			CheckInterval:    time.Millisecond * 10,
			ScanInterval:     time.Hour * 7 * 24,
			MissingTolerance: time.Hour * 24,
			DropTolerance:    time.Hour * 24,
		}))
		gc.Start()

		time.Sleep(time.Millisecond * 20)
		assert.NotPanics(t, func() {
			gc.Close()
		})
	})

	t.Run("with nil cli", func(t *testing.T) {
		gc := NewTestGarbageCollector(mt, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
			Cli:              nil,
			Enabled:          true,
			CheckInterval:    time.Millisecond * 10,
			ScanInterval:     time.Hour * 7 * 24,
			MissingTolerance: time.Hour * 24,
			DropTolerance:    time.Hour * 24,
		}))
		assert.NotPanics(t, func() {
			gc.Start()
		})

		assert.NotPanics(t, func() {
			gc.Close()
		})
	})
}

func validateMinioPrefixElements(t *testing.T, manager *storage.RemoteChunkManager, bucketName string, prefix string, elements []string) {
	cli := manager.UnderlyingObjectStorage().(*storage.MinioObjectStorage).Client
	var current []string
	for info := range cli.ListObjects(context.TODO(), bucketName, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		current = append(current, info.Key)
	}
	assert.ElementsMatch(t, elements, current)
}

func Test_garbageCollector_scan(t *testing.T) {
	bucketName := `datacoord-ut` + strings.ToLower(funcutil.RandomString(8))
	rootPath := paramtable.Get().MinioCfg.RootPath.GetValue()
	// TODO change to Params
	cli, inserts, stats, delta, others, err := initUtOSSEnv(bucketName, rootPath, 4)
	require.NoError(t, err)

	mt, dm, err := newMemoryMetaWithSnapshot(t)
	assert.NoError(t, err)

	t.Run("key is reference", func(t *testing.T) {
		gc := NewTestGarbageCollector(mt, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
			Cli:              cli,
			Enabled:          true,
			CheckInterval:    time.Minute * 30,
			ScanInterval:     time.Hour * 7 * 24,
			MissingTolerance: time.Hour * 24,
			DropTolerance:    time.Hour * 24,
		}))
		gc.RecycleUnusedBinlogFiles(context.TODO())

		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentInsertLogPath), inserts)
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentStatslogPath), stats)
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentDeltaLogPath), delta)
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, `indexes`), others)
		gc.Close()
	})

	t.Run("missing all but save tolerance", func(t *testing.T) {
		gc := NewTestGarbageCollector(mt, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
			Cli:              cli,
			Enabled:          true,
			CheckInterval:    time.Minute * 30,
			ScanInterval:     time.Hour * 7 * 24,
			MissingTolerance: time.Hour * 24,
			DropTolerance:    time.Hour * 24,
		}))
		gc.RecycleUnusedBinlogFiles(context.TODO())

		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentInsertLogPath), inserts)
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentStatslogPath), stats)
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentDeltaLogPath), delta)
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, `indexes`), others)

		gc.Close()
	})
	t.Run("hit, no gc", func(t *testing.T) {
		segment := meta.BuildSegment(1, 10, 100, "ch")
		segment.State = commonpb.SegmentState_Flushed
		segment.Binlogs = []*datapb.FieldBinlog{getFieldBinlogPaths(0, inserts[0])}
		segment.Statslogs = []*datapb.FieldBinlog{getFieldBinlogPaths(0, stats[0])}
		segment.Deltalogs = []*datapb.FieldBinlog{getFieldBinlogPaths(0, delta[0])}
		err = mt.AddSegment(context.TODO(), segment)
		require.NoError(t, err)

		gc := NewTestGarbageCollector(mt, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
			Cli:              cli,
			Enabled:          true,
			CheckInterval:    time.Minute * 30,
			ScanInterval:     time.Hour * 7 * 24,
			MissingTolerance: time.Hour * 24,
			DropTolerance:    time.Hour * 24,
		}))
		gc.Start()
		gc.RecycleUnusedBinlogFiles(context.TODO())
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentInsertLogPath), inserts)
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentStatslogPath), stats)
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentDeltaLogPath), delta)
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, `indexes`), others)

		gc.Close()
	})

	t.Run("dropped gc one", func(t *testing.T) {
		segment := meta.BuildSegment(1, 10, 100, "ch")
		segment.State = commonpb.SegmentState_Dropped
		segment.DroppedAt = uint64(time.Now().Add(-time.Hour).UnixNano())
		segment.Binlogs = []*datapb.FieldBinlog{getFieldBinlogPaths(0, inserts[0])}
		segment.Statslogs = []*datapb.FieldBinlog{getFieldBinlogPaths(0, stats[0])}
		segment.Deltalogs = []*datapb.FieldBinlog{getFieldBinlogPaths(0, delta[0])}

		mt.DropSegment(context.TODO(), segment.ID)
		err = mt.AddSegment(context.TODO(), segment)
		require.NoError(t, err)

		gc := NewTestGarbageCollector(mt, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
			Cli:              cli,
			Enabled:          true,
			CheckInterval:    time.Minute * 30,
			ScanInterval:     time.Hour * 7 * 24,
			MissingTolerance: time.Hour * 24,
			DropTolerance:    0,
		}))
		signal := make(chan gcCmd)
		gc.RecycleDroppedSegments(context.TODO(), signal)
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentInsertLogPath), inserts[1:])
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentStatslogPath), stats[1:])
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentDeltaLogPath), delta[1:])
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, `indexes`), others)

		gc.Close()
	})
	t.Run("missing gc all", func(t *testing.T) {
		gc := NewTestGarbageCollector(mt, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
			Cli:              cli,
			Enabled:          true,
			CheckInterval:    time.Minute * 30,
			ScanInterval:     time.Hour * 7 * 24,
			MissingTolerance: 0,
			DropTolerance:    0,
		}))
		gc.Start()
		gc.RecycleUnusedBinlogFiles(context.TODO())
		signal := make(chan gcCmd)
		gc.RecycleDroppedSegments(context.TODO(), signal)

		// bad path shall remains since datacoord cannot determine file is garbage or not if path is not valid
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentInsertLogPath), inserts[1:2])
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentStatslogPath), stats[1:2])
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentDeltaLogPath), delta[1:2])
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, `indexes`), others)

		gc.Close()
	})

	t.Run("list object with error", func(t *testing.T) {
		gc := NewTestGarbageCollector(mt, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
			Cli:              cli,
			Enabled:          true,
			CheckInterval:    time.Minute * 30,
			ScanInterval:     time.Hour * 7 * 24,
			MissingTolerance: 0,
			DropTolerance:    0,
		}))
		gc.Start()
		gc.RecycleUnusedBinlogFiles(context.TODO())

		// bad path shall remains since datacoord cannot determine file is garbage or not if path is not valid
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentInsertLogPath), inserts[1:2])
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentStatslogPath), stats[1:2])
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentDeltaLogPath), delta[1:2])
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, `indexes`), others)

		gc.Close()
	})

	cleanupOSS(cli, bucketName, rootPath)
}

// Test_garbageCollector_importingSegmentStatsKept pins that a stats file under
// an Importing segment is retained even though its log ID is not registered in
// Statslogs yet. Import V3 pre-registers the segment at task creation but
// persists Statslogs only at acceptance, while the PK stats file is already
// written under stats_log/ and the task may retry indefinitely.
func Test_garbageCollector_importingSegmentStatsKept(t *testing.T) {
	rootPath := paramtable.Get().MinioCfg.RootPath.GetValue()
	newGC := func(mt *meta.Meta, dm *snapshot.SnapshotTestMetas, cli *storage.RemoteChunkManager) *GarbageCollector {
		return NewTestGarbageCollector(mt, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
			Cli:              cli,
			Enabled:          true,
			CheckInterval:    time.Minute * 30,
			ScanInterval:     time.Hour * 7 * 24,
			MissingTolerance: 0,
			DropTolerance:    time.Hour * 24,
		}))
	}

	t.Run("importing segment keeps unregistered stats", func(t *testing.T) {
		bucketName := `datacoord-ut` + strings.ToLower(funcutil.RandomString(8))
		cli, _, stats, _, _, err := initUtOSSEnv(bucketName, rootPath, 1)
		require.NoError(t, err)

		mt, dm, err := newMemoryMetaWithSnapshot(t)
		require.NoError(t, err)
		segment := meta.BuildSegment(1, 10, 100, "ch")
		segment.State = commonpb.SegmentState_Importing
		segment.IsImporting = true
		require.NoError(t, mt.AddSegment(context.TODO(), segment))

		gc := newGC(mt, dm, cli)
		gc.RecycleUnusedBinlogFiles(context.TODO())
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentStatslogPath), stats)
		gc.Close()
		cleanupOSS(cli, bucketName, rootPath)
	})

	t.Run("flushed segment without stats registration still collected", func(t *testing.T) {
		bucketName := `datacoord-ut` + strings.ToLower(funcutil.RandomString(8))
		cli, _, stats, _, _, err := initUtOSSEnv(bucketName, rootPath, 1)
		require.NoError(t, err)
		require.Len(t, stats, 1)

		mt, dm, err := newMemoryMetaWithSnapshot(t)
		require.NoError(t, err)
		segment := meta.BuildSegment(1, 10, 100, "ch")
		segment.State = commonpb.SegmentState_Flushed
		require.NoError(t, mt.AddSegment(context.TODO(), segment))

		gc := newGC(mt, dm, cli)
		gc.RecycleUnusedBinlogFiles(context.TODO())
		validateMinioPrefixElements(t, cli, bucketName, path.Join(rootPath, common.SegmentStatslogPath), []string{})
		gc.Close()
		cleanupOSS(cli, bucketName, rootPath)
	})
}

// initialize unit test sso env
func initUtOSSEnv(bucket, root string, n int) (mcm *storage.RemoteChunkManager, inserts []string, stats []string, delta []string, other []string, err error) {
	paramtable.Init()

	if Params.MinioCfg.UseSSL.GetAsBool() && len(Params.MinioCfg.SslCACert.GetValue()) > 0 {
		err := os.Setenv("SSL_CERT_FILE", Params.MinioCfg.SslCACert.GetValue())
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
	}

	cli, err := minio.New(Params.MinioCfg.Address.GetValue(), &minio.Options{
		Creds:  credentials.NewStaticV4(Params.MinioCfg.AccessKeyID.GetValue(), Params.MinioCfg.SecretAccessKey.GetValue(), ""),
		Secure: Params.MinioCfg.UseSSL.GetAsBool(),
	})
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	has, err := cli.BucketExists(context.TODO(), bucket)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	if !has {
		err = cli.MakeBucket(context.TODO(), bucket, minio.MakeBucketOptions{})
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
	}
	inserts = make([]string, 0, n)
	stats = make([]string, 0, n)
	delta = make([]string, 0, n)
	other = make([]string, 0, n)

	content := []byte("test")
	for i := 0; i < n; i++ {
		reader := bytes.NewReader(content)
		// collID/partID/segID/fieldID/fileName
		// [str]/id/id/string/string

		var token string
		if i == 1 {
			token = path.Join(strconv.Itoa(i), strconv.Itoa(i), "error-seg-id", strconv.Itoa(i), fmt.Sprint(rand.Int63()))
		} else {
			token = path.Join(strconv.Itoa(1+i), strconv.Itoa(10+i), strconv.Itoa(100+i), strconv.Itoa(i), fmt.Sprint(rand.Int63()))
		}
		// insert
		filePath := path.Join(root, common.SegmentInsertLogPath, token)
		info, err := cli.PutObject(context.TODO(), bucket, filePath, reader, int64(len(content)), minio.PutObjectOptions{})
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
		inserts = append(inserts, info.Key)
		// stats
		filePath = path.Join(root, common.SegmentStatslogPath, token)
		info, err = cli.PutObject(context.TODO(), bucket, filePath, reader, int64(len(content)), minio.PutObjectOptions{})
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
		stats = append(stats, info.Key)

		// delta
		if i == 1 {
			token = path.Join(strconv.Itoa(i), strconv.Itoa(i), "error-seg-id", fmt.Sprint(rand.Int63()))
		} else {
			token = path.Join(strconv.Itoa(1+i), strconv.Itoa(10+i), strconv.Itoa(100+i), fmt.Sprint(rand.Int63()))
		}
		filePath = path.Join(root, common.SegmentDeltaLogPath, token)
		info, err = cli.PutObject(context.TODO(), bucket, filePath, reader, int64(len(content)), minio.PutObjectOptions{})
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
		delta = append(delta, info.Key)

		// other
		filePath = path.Join(root, `indexes`, token)
		info, err = cli.PutObject(context.TODO(), bucket, filePath, reader, int64(len(content)), minio.PutObjectOptions{})
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
		other = append(other, info.Key)
	}
	mcm = storage.NewRemoteChunkManagerForTesting(
		cli,
		bucket,
		root,
	)
	return mcm, inserts, stats, delta, other, nil
}

func cleanupOSS(chunkManager *storage.RemoteChunkManager, bucket, root string) {
	cli := chunkManager.UnderlyingObjectStorage().(*storage.MinioObjectStorage).Client
	ch := cli.ListObjects(context.TODO(), bucket, minio.ListObjectsOptions{Prefix: root, Recursive: true})
	cli.RemoveObjects(context.TODO(), bucket, ch, minio.RemoveObjectsOptions{})
	cli.RemoveBucket(context.TODO(), bucket)
}

func createMetaForRecycleUnusedIndexes(catalog metastore.DataCoordCatalog) (*meta.Meta, *index.IndexMeta) {
	var (
		ctx    = context.Background()
		collID = UniqueID(100)
		// partID = UniqueID(200)
		fieldID = UniqueID(300)
		indexID = UniqueID(400)
	)
	im := &index.IndexMeta{
		Catalog: catalog,
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			collID: {
				indexID: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID,
					IndexID:         indexID,
					IndexName:       "_default_idx",
					IsDeleted:       false,
					CreateTime:      10,
					TypeParams:      nil,
					IndexParams:     nil,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
				indexID + 1: {
					TenantID:        "",
					CollectionID:    collID,
					FieldID:         fieldID + 1,
					IndexID:         indexID + 1,
					IndexName:       "_default_idx_101",
					IsDeleted:       true,
					CreateTime:      0,
					TypeParams:      nil,
					IndexParams:     nil,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
			collID + 1: {
				indexID + 10: {
					TenantID:        "",
					CollectionID:    collID + 1,
					FieldID:         fieldID + 10,
					IndexID:         indexID + 10,
					IndexName:       "index",
					IsDeleted:       true,
					CreateTime:      10,
					TypeParams:      nil,
					IndexParams:     nil,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
		SegmentBuildInfo: index.NewSegmentIndexBuildInfo(),
	}
	m := &meta.Meta{
		Ctx:          ctx,
		Catalog:      catalog,
		Collections:  nil,
		Segments:     nil,
		ChannelCPs:   meta.NewChannelCps(),
		ChunkManager: nil,
		IndexCatalog: im,
	}

	return m, im
}

func TestGarbageCollector_recycleUnusedIndexes(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		catalog := catalogmocks.NewDataCoordCatalog(t)
		catalog.On("DropIndex",
			mock.Anything,
			mock.Anything,
			mock.Anything,
		).Return(nil)
		m, im := createMetaForRecycleUnusedIndexes(catalog)
		gc := NewTestGarbageCollector(m, nil, GcOption{IndexMeta: im})
		gc.recycleUnusedIndexes(context.TODO(), nil)
	})

	t.Run("fail", func(t *testing.T) {
		catalog := catalogmocks.NewDataCoordCatalog(t)
		catalog.On("DropIndex",
			mock.Anything,
			mock.Anything,
			mock.Anything,
		).Return(errors.New("fail"))
		m, im := createMetaForRecycleUnusedIndexes(catalog)
		gc := NewTestGarbageCollector(m, nil, GcOption{IndexMeta: im})
		gc.recycleUnusedIndexes(context.TODO(), nil)
	})
}

func createMetaForRecycleUnusedSegIndexes(catalog metastore.DataCoordCatalog) (*meta.Meta, *snapshot.SnapshotTestMetas) {
	var (
		ctx    = context.Background()
		collID = UniqueID(100)
		partID = UniqueID(200)
		// fieldID = UniqueID(300)
		indexID = UniqueID(400)
		segID   = UniqueID(500)
	)
	segments := map[int64]*meta.SegmentInfo{
		segID: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:            segID,
				CollectionID:  collID,
				PartitionID:   partID,
				InsertChannel: "",
				NumOfRows:     1026,
				State:         commonpb.SegmentState_Flushed,
			},
		},
		segID + 1: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:            segID + 1,
				CollectionID:  collID,
				PartitionID:   partID,
				InsertChannel: "",
				NumOfRows:     1026,
				State:         commonpb.SegmentState_Dropped,
			},
		},
	}
	segIndexes := typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]]()
	segIdx0 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx0.Insert(indexID, &model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             1026,
		IndexID:             indexID,
		BuildID:             meta.BuildID,
		NodeID:              1,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      10,
		IndexFileKeys:       []string{"file1", "file2"},
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIdx1 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx1.Insert(indexID, &model.SegmentIndex{
		SegmentID:           segID + 1,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             1026,
		IndexID:             indexID,
		BuildID:             meta.BuildID + 1,
		NodeID:              1,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      10,
		IndexFileKeys:       []string{"file1", "file2"},
		IndexSerializedSize: 0,
		WriteHandoff:        false,
	})
	segIndexes.Insert(segID, segIdx0)
	segIndexes.Insert(segID+1, segIdx1)
	im := &index.IndexMeta{
		Catalog:          catalog,
		SegmentIndexes:   segIndexes,
		Indexes:          map[UniqueID]map[UniqueID]*model.Index{},
		SegmentBuildInfo: index.NewSegmentIndexBuildInfo(),
		KeyLock:          lock.NewKeyLock[UniqueID](),
	}
	mt := &meta.Meta{
		Ctx:          ctx,
		Catalog:      catalog,
		Collections:  nil,
		Segments:     meta.NewSegmentsInfo(),
		ChannelCPs:   nil,
		ChunkManager: nil,
		IndexCatalog: im,
	}

	im.SegmentBuildInfo.Add(&model.SegmentIndex{
		SegmentID:           segID,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             1026,
		IndexID:             indexID,
		BuildID:             meta.BuildID,
		NodeID:              1,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      10,
		IndexFileKeys:       []string{"file1", "file2"},
		IndexSerializedSize: 0,
	})

	im.SegmentBuildInfo.Add(&model.SegmentIndex{
		SegmentID:           segID + 1,
		CollectionID:        collID,
		PartitionID:         partID,
		NumRows:             1026,
		IndexID:             indexID,
		BuildID:             meta.BuildID + 1,
		NodeID:              1,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      10,
		IndexFileKeys:       []string{"file1", "file2"},
		IndexSerializedSize: 0,
	})

	for id, segment := range segments {
		mt.Segments.SetSegment(id, segment)
	}
	sm := &snapshot.SnapshotMeta{}
	mt.CompactionProtection = sm
	return mt, &snapshot.SnapshotTestMetas{IndexMeta: im, SnapshotMeta: sm}
}

func TestGarbageCollector_recycleUnusedSegIndexes(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		mockChunkManager := mocks.NewChunkManager(t)
		mockChunkManager.EXPECT().RootPath().Return("root")
		mockChunkManager.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
		catalog := catalogmocks.NewDataCoordCatalog(t)
		catalog.On("DropSegmentIndex",
			mock.Anything,
			mock.Anything,
			mock.Anything,
			mock.Anything,
			mock.Anything,
		).Return(nil)
		m, dm := createMetaForRecycleUnusedSegIndexes(catalog)
		gc := NewTestGarbageCollector(m, nil, GcTestDomainOption(dm, GcOption{
			Cli: mockChunkManager,
		}))
		// Snapshot layer transparent: no buildID is blocked.
		mockIsBuildIDBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsBuildIDGCBlocked).Return(false).Build()
		defer mockIsBuildIDBlocked.UnPatch()
		gc.RecycleUnusedSegIndexes(context.TODO(), nil)
	})

	t.Run("fail", func(t *testing.T) {
		catalog := catalogmocks.NewDataCoordCatalog(t)
		mockChunkManager := mocks.NewChunkManager(t)
		mockChunkManager.EXPECT().RootPath().Return("root")
		mockChunkManager.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
		catalog.On("DropSegmentIndex",
			mock.Anything,
			mock.Anything,
			mock.Anything,
			mock.Anything,
			mock.Anything,
		).Return(errors.New("fail"))
		m, dm := createMetaForRecycleUnusedSegIndexes(catalog)
		gc := NewTestGarbageCollector(m, nil, GcTestDomainOption(dm, GcOption{
			Cli: mockChunkManager,
		}))
		mockIsBuildIDBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsBuildIDGCBlocked).Return(false).Build()
		defer mockIsBuildIDBlocked.UnPatch()
		gc.RecycleUnusedSegIndexes(context.TODO(), nil)
	})

	t.Run("uses latest segment index when candidate is stale", func(t *testing.T) {
		const (
			collID  = UniqueID(100)
			partID  = UniqueID(200)
			segID   = UniqueID(300)
			indexID = UniqueID(400)
			buildID = UniqueID(2000)
		)

		catalog := catalogmocks.NewDataCoordCatalog(t)
		catalog.EXPECT().DropSegmentIndex(mock.Anything, collID, partID, segID, buildID).Return(nil)

		im := &index.IndexMeta{
			Catalog:          catalog,
			SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
			Indexes:          map[UniqueID]map[UniqueID]*model.Index{},
			SegmentBuildInfo: index.NewSegmentIndexBuildInfo(),
			KeyLock:          lock.NewKeyLock[UniqueID](),
		}

		mt := &meta.Meta{
			Segments: meta.NewSegmentsInfo(),

			IndexCatalog: im,
		}
		sm := &snapshot.SnapshotMeta{}
		mt.CompactionProtection = sm
		latest := &model.SegmentIndex{
			SegmentID:             segID,
			CollectionID:          collID,
			PartitionID:           partID,
			IndexID:               indexID,
			BuildID:               buildID,
			NodeID:                1,
			IndexVersion:          1,
			IndexStorePathVersion: 1,
			IndexState:            commonpb.IndexState_Finished,
			IndexFileKeys:         []string{"file1", "file2"},
		}
		im.SegmentBuildInfo.Add(latest)
		segIdxes := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
		segIdxes.Insert(indexID, latest)
		im.SegmentIndexes.Insert(segID, segIdxes)

		stale := model.CloneSegmentIndex(latest)
		stale.IndexState = commonpb.IndexState_InProgress
		stale.IndexFileKeys = nil
		mockAll := mockey.Mock((*index.IndexMeta).GetAllSegIndexes).To(func(*index.IndexMeta) map[int64]*model.SegmentIndex {
			return map[int64]*model.SegmentIndex{buildID: stale}
		}).Build()
		defer mockAll.UnPatch()

		mockIsBuildIDBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsBuildIDGCBlocked).Return(false).Build()
		defer mockIsBuildIDBlocked.UnPatch()

		cm := mocks.NewChunkManager(t)
		cm.EXPECT().RootPath().Return("root")
		cm.EXPECT().Remove(mock.Anything, "root/index_v1/100/200/300/2000/1/file1").Return(nil)
		cm.EXPECT().Remove(mock.Anything, "root/index_v1/100/200/300/2000/1/file2").Return(nil)

		gc := NewTestGarbageCollector(mt, nil, GcTestDomainOption(&snapshot.SnapshotTestMetas{IndexMeta: im, SnapshotMeta: sm}, GcOption{Cli: cm}))
		gc.RecycleUnusedSegIndexes(context.TODO(), nil)

		_, ok := im.SegmentBuildInfo.Get(buildID)
		assert.False(t, ok)
	})

	t.Run("skip when latest segment index is still in progress", func(t *testing.T) {
		const (
			collID  = UniqueID(100)
			partID  = UniqueID(200)
			segID   = UniqueID(300)
			indexID = UniqueID(400)
			buildID = UniqueID(2000)
		)

		catalog := catalogmocks.NewDataCoordCatalog(t)
		im := &index.IndexMeta{
			Catalog:          catalog,
			SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
			Indexes:          map[UniqueID]map[UniqueID]*model.Index{},
			SegmentBuildInfo: index.NewSegmentIndexBuildInfo(),
			KeyLock:          lock.NewKeyLock[UniqueID](),
		}
		mt := &meta.Meta{
			Segments:     meta.NewSegmentsInfo(),
			IndexCatalog: im,
		}
		sm := &snapshot.SnapshotMeta{}
		mt.CompactionProtection = sm
		latest := &model.SegmentIndex{
			SegmentID:             segID,
			CollectionID:          collID,
			PartitionID:           partID,
			IndexID:               indexID,
			BuildID:               buildID,
			NodeID:                1,
			IndexVersion:          1,
			IndexStorePathVersion: 1,
			IndexState:            commonpb.IndexState_InProgress,
			IndexFileKeys:         []string{"file1"},
		}
		im.SegmentBuildInfo.Add(latest)

		stale := model.CloneSegmentIndex(latest)
		stale.IndexState = commonpb.IndexState_Finished
		mockAll := mockey.Mock((*index.IndexMeta).GetAllSegIndexes).To(func(*index.IndexMeta) map[int64]*model.SegmentIndex {
			return map[int64]*model.SegmentIndex{buildID: stale}
		}).Build()
		defer mockAll.UnPatch()

		cm := mocks.NewChunkManager(t)
		gc := NewTestGarbageCollector(mt, nil, GcTestDomainOption(&snapshot.SnapshotTestMetas{IndexMeta: im, SnapshotMeta: sm}, GcOption{Cli: cm}))
		gc.RecycleUnusedSegIndexes(context.TODO(), nil)

		_, ok := im.SegmentBuildInfo.Get(buildID)
		assert.True(t, ok)
		catalog.AssertNotCalled(t, "DropSegmentIndex", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		cm.AssertNotCalled(t, "Remove", mock.Anything, mock.Anything)
	})

	t.Run("remove finished segment index meta without recorded files", func(t *testing.T) {
		const (
			collID  = UniqueID(100)
			partID  = UniqueID(200)
			segID   = UniqueID(300)
			indexID = UniqueID(400)
			buildID = UniqueID(2000)
		)

		catalog := catalogmocks.NewDataCoordCatalog(t)
		catalog.EXPECT().DropSegmentIndex(mock.Anything, collID, partID, segID, buildID).Return(nil)
		im := &index.IndexMeta{
			Catalog:          catalog,
			SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
			Indexes:          map[UniqueID]map[UniqueID]*model.Index{},
			SegmentBuildInfo: index.NewSegmentIndexBuildInfo(),
			KeyLock:          lock.NewKeyLock[UniqueID](),
		}
		mt := &meta.Meta{
			Segments:     meta.NewSegmentsInfo(),
			IndexCatalog: im,
		}
		sm := &snapshot.SnapshotMeta{}
		mt.CompactionProtection = sm
		im.SegmentBuildInfo.Add(&model.SegmentIndex{
			SegmentID:             segID,
			CollectionID:          collID,
			PartitionID:           partID,
			IndexID:               indexID,
			BuildID:               buildID,
			NodeID:                1,
			IndexVersion:          1,
			IndexStorePathVersion: 1,
			IndexState:            commonpb.IndexState_Finished,
			IndexFileKeys:         nil,
		})

		cm := mocks.NewChunkManager(t)
		cm.EXPECT().RootPath().Return("root")

		gc := NewTestGarbageCollector(mt, nil, GcTestDomainOption(&snapshot.SnapshotTestMetas{IndexMeta: im, SnapshotMeta: sm}, GcOption{Cli: cm}))
		gc.RecycleUnusedSegIndexes(context.TODO(), nil)

		_, ok := im.SegmentBuildInfo.Get(buildID)
		assert.False(t, ok)
	})
}

func TestGarbageCollector_recycleUnusedIndexFilesV0(t *testing.T) {
	ctx := t.Context()
	mt, dm, cm := newGCProtectionFixture(t)
	gc := NewGarbageCollector(mt, nil, GcTestDomainOption(dm, GcOption{Cli: cm}))
	t.Cleanup(gc.Close)
	dm.IndexMeta.SegmentBuildInfo.Add(&model.SegmentIndex{
		BuildID: 601, CollectionID: 100, PartitionID: 200, SegmentID: 501,
		IndexState: commonpb.IndexState_InProgress,
	})
	root := path.Join(cm.RootPath(), common.SegmentIndexV0Path)
	orphan := path.Join(root, "600/1/200/500/file")
	active := path.Join(root, "601/1/200/501/file")
	published := path.Join(root, "602/1/200/502/file")
	for _, file := range []string{orphan, active, published} {
		require.NoError(t, cm.Write(ctx, file, []byte("data")))
	}
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 502, CollectionID: 100, PartitionID: 200, State: commonpb.SegmentState_Importing, IsImporting: true,
	})))
	t.Run("list error", func(t *testing.T) {
		patch := mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).Return(errors.New("list failed")).Build()
		defer patch.UnPatch()
		gc.RecycleUnusedIndexFilesV0(ctx)
		assert.FileExists(t, orphan)
	})
	t.Run("remove error", func(t *testing.T) {
		patch := mockey.Mock((*storage.LocalChunkManager).Remove).Return(errors.New("remove failed")).Build()
		defer patch.UnPatch()
		gc.RecycleUnusedIndexFilesV0(ctx)
		assert.Equal(t, 1, patch.Times())
		assert.FileExists(t, orphan)
	})
	// Finish restore between GC's initial build lookup and its per-file check.
	var walk func(*storage.LocalChunkManager, context.Context, string, bool, storage.ChunkObjectWalkFunc) error
	patch := mockey.Mock((*storage.LocalChunkManager).WalkWithPrefix).Origin(&walk).To(
		func(c *storage.LocalChunkManager, ctx context.Context, prefix string, recursive bool, visit storage.ChunkObjectWalkFunc) error {
			if recursive && prefix == path.Join(root, "602")+"/" {
				dm.IndexMeta.SegmentBuildInfo.Add(&model.SegmentIndex{
					BuildID: 602, CollectionID: 100, PartitionID: 200, SegmentID: 502,
					IndexState: commonpb.IndexState_Finished, IndexVersion: 1, IndexFileKeys: []string{"file"},
				})
				require.NoError(t, mt.UpdateSegmentsInfo(ctx, meta.UpdateStatusOperator(502, commonpb.SegmentState_Flushed), meta.UpdateIsImporting(502, false)))
			}
			return walk(c, ctx, prefix, recursive, visit)
		}).Build()
	defer patch.UnPatch()
	gc.RecycleUnusedIndexFilesV0(ctx)
	assert.NoFileExists(t, orphan)
	assert.FileExists(t, active)
	assert.False(t, mt.GetSegment(ctx, 502).GetIsImporting())
	assert.FileExists(t, published)
}

func TestGetAllIndexFilesOfIndex_PathVersions(t *testing.T) {
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("root")

	gc := &GarbageCollector{
		Option: GcOption{Cli: cm},
	}

	t.Run("v0 legacy path", func(t *testing.T) {
		segIdx := &model.SegmentIndex{
			CollectionID:          100,
			PartitionID:           200,
			SegmentID:             300,
			BuildID:               1000,
			IndexVersion:          1,
			IndexStorePathVersion: 0,
			IndexFileKeys:         []string{"file1", "file2"},
		}
		files := gc.GetAllIndexFilesOfIndex(segIdx)
		assert.Contains(t, files, "root/index_files/1000/1/200/300/file1")
		assert.Contains(t, files, "root/index_files/1000/1/200/300/file2")
		assert.Len(t, files, 2)
	})

	t.Run("v1 collection-partitioned path", func(t *testing.T) {
		segIdx := &model.SegmentIndex{
			CollectionID:          100,
			PartitionID:           200,
			SegmentID:             300,
			BuildID:               1000,
			IndexVersion:          1,
			IndexStorePathVersion: 1,
			IndexFileKeys:         []string{"file1", "file2"},
		}
		files := gc.GetAllIndexFilesOfIndex(segIdx)
		assert.Contains(t, files, "root/index_v1/100/200/300/1000/1/file1")
		assert.Contains(t, files, "root/index_v1/100/200/300/1000/1/file2")
		assert.Len(t, files, 2)
	})
}

func TestGarbageCollector_recycleUnusedIndexFilesV0_Restore(t *testing.T) {
	ctx := t.Context()
	mt, dm, err := newMemoryMetaWithSnapshot(t)
	require.NoError(t, err)
	t.Cleanup(dm.SnapshotMeta.Close)
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	gc := NewGarbageCollector(mt, nil, GcTestDomainOption(dm, GcOption{Cli: cm, MissingTolerance: 24 * time.Hour}))
	t.Cleanup(gc.Close)
	for _, seg := range []*datapb.SegmentInfo{
		{ID: 301, State: commonpb.SegmentState_Importing},
		{ID: 302, State: commonpb.SegmentState_Flushed, IsImporting: true},
	} {
		seg.CollectionID, seg.PartitionID = 100, 200
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(seg)))
	}
	// A V1 collection ID can also name an unrelated legacy build.
	dm.IndexMeta.SegmentBuildInfo.Add(&model.SegmentIndex{
		BuildID: 2000, CollectionID: 100, PartitionID: 200, SegmentID: 300,
		IndexVersion: 1, IndexStorePathVersion: 1, IndexState: commonpb.IndexState_Finished,
		IndexFileKeys: []string{"live"},
	})
	dm.IndexMeta.SegmentBuildInfo.Add(&model.SegmentIndex{
		BuildID: 1000, CollectionID: 100, PartitionID: 200, SegmentID: 300,
		IndexVersion: 1, IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"live"},
	})
	old := time.Now().Add(-25 * time.Hour)
	write := func(key string, fresh bool) string {
		t.Helper()
		file := path.Join(cm.RootPath(), key)
		require.NoError(t, cm.Write(ctx, file, []byte("data")))
		if !fresh {
			require.NoError(t, os.Chtimes(file, old, old))
		}
		return file
	}
	orphan := write("index_files/100/1/200/300/orphan", false)
	stale := write("index_files/1000/1/200/300/stale", false)
	restoring := write("index_files/101/1/200/301/copied", false)
	flagged := write("index_files/102/1/200/302/copied", false)
	keep := []string{
		restoring, flagged,
		write("index_files/100/1/200/300/fresh", true),
		write("index_files/100/1/200/bad/malformed", false),
		write("index_files/100/bad/200/300/keep", false),
		write("index_files/1000/1/200/300/live", false),
		write("index_v1/100/200/300/2000/1/live", false),
		write("index_v1/100/200/300/999/1/orphan", false),
	}
	gc.RecycleUnusedIndexFilesV0(ctx)
	assert.NoFileExists(t, orphan)
	assert.NoFileExists(t, stale)
	for _, f := range keep {
		assert.FileExists(t, f)
	}

	// Failed copies remain eligible for cleanup after the flag clears.
	require.NoError(t, mt.UpdateSegmentsInfo(ctx, meta.UpdateIsImporting(302, false)))
	gc.RecycleUnusedIndexFilesV0(ctx)
	assert.FileExists(t, restoring)
	assert.NoFileExists(t, flagged)
}

func TestGarbageCollector_OrphanIndexScheduling(t *testing.T) {
	for _, version := range []indexpb.IndexStorePathVersion{0, 1} {
		for _, tc := range []struct {
			name           string
			state          commonpb.SegmentState
			isImporting    bool
			publishOnStart bool
			wantTasks      int32
			wantRemoved    bool
		}{
			{name: "importing", state: commonpb.SegmentState_Importing},
			{name: "import_flag", state: commonpb.SegmentState_Flushed, isImporting: true},
			{name: "dropped", state: commonpb.SegmentState_Dropped},
			{name: "orphan", state: commonpb.SegmentState_Flushed, wantTasks: 1, wantRemoved: true},
			{name: "published_after_submit", state: commonpb.SegmentState_Flushed, publishOnStart: true, wantTasks: 1},
		} {
			t.Run(fmt.Sprintf("v%d/%s", version, tc.name), func(t *testing.T) {
				ctx := t.Context()
				mt, dm, cm := newGCProtectionFixture(t)
				mt.Segments.SetSegment(300, meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID: 300, CollectionID: 100, PartitionID: 200, State: tc.state, IsImporting: tc.isImporting,
				}))
				file := metautil.NewIndexPathBuilder(cm.RootPath(), version, 100, 200, 300, 400, 1).BuildFilePath("file")
				require.NoError(t, cm.Write(ctx, file, []byte("data")))
				old := time.Now().Add(-2 * time.Hour)
				require.NoError(t, os.Chtimes(file, old, old))

				// Run after submission but before the worker rechecks the build.
				tasks := atomic.NewInt32(0)
				pool := conc.NewPool[struct{}](1, conc.WithPreHandler(func() {
					tasks.Inc()
					if tc.publishOnStart {
						dm.IndexMeta.SegmentBuildInfo.Add(&model.SegmentIndex{
							BuildID: 400, CollectionID: 100, PartitionID: 200, SegmentID: 300,
							IndexVersion: 1, IndexStorePathVersion: version, IndexState: commonpb.IndexState_Finished,
							IndexFileKeys: []string{"file"},
						})
					}
				}))
				t.Cleanup(pool.Release)
				gc := &GarbageCollector{Meta: mt, Option: GcTestDomainOption(dm, GcOption{
					Cli: cm, MissingTolerance: time.Hour, removeObjectPool: pool,
				})}
				if metautil.IsCollectionRooted(version) {
					gc.recycleUnusedIndexFilesV1(ctx)
				} else {
					gc.RecycleUnusedIndexFilesV0(ctx)
				}

				assert.Equal(t, tc.wantTasks, tasks.Load())
				if tc.wantRemoved {
					assert.NoFileExists(t, file)
				} else {
					assert.FileExists(t, file)
				}
			})
		}
	}
}

func TestGarbageCollector_recycleUnusedIndexFilesV1(t *testing.T) {
	const (
		collID  = UniqueID(100)
		partID  = UniqueID(200)
		segID   = UniqueID(300)
		indexID = UniqueID(400)
	)
	newMeta := func(t *testing.T) *meta.Meta {
		im := &index.IndexMeta{
			Catalog:          catalogmocks.NewDataCoordCatalog(t),
			SegmentIndexes:   typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]](),
			Indexes:          map[UniqueID]map[UniqueID]*model.Index{},
			SegmentBuildInfo: index.NewSegmentIndexBuildInfo(),
			KeyLock:          lock.NewKeyLock[UniqueID](),
		}
		m := &meta.Meta{
			Segments:     meta.NewSegmentsInfo(),
			IndexCatalog: im,
		}
		m.CompactionProtection = &snapshot.SnapshotMeta{}
		add := func(buildID UniqueID, state commonpb.IndexState, keys []string) {
			m.IndexCatalog.(*index.IndexMeta).SegmentBuildInfo.Add(&model.SegmentIndex{
				BuildID: buildID, CollectionID: collID, PartitionID: partID, SegmentID: segID, IndexID: indexID,
				IndexVersion: 2, IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
				IndexState: state, IndexFileKeys: keys,
			})
		}
		add(2000, commonpb.IndexState_Finished, []string{"file1"})
		add(2001, commonpb.IndexState_InProgress, nil)
		add(2002, commonpb.IndexState_Failed, nil) // aborted; meta GC removes the record first
		return m
	}
	old := time.Now().Add(-2 * time.Hour)
	walk := func(files map[string]time.Time) func(context.Context, string, bool, storage.ChunkObjectWalkFunc) error {
		return func(_ context.Context, prefix string, recursive bool, fn storage.ChunkObjectWalkFunc) error {
			assert.Equal(t, "root/index_v1/", prefix)
			assert.True(t, recursive)
			for file, mt := range files {
				if !fn(&storage.ChunkObjectInfo{FilePath: file, ModifyTime: mt}) {
					break
				}
			}
			return nil
		}
	}
	collectRemoved := func(cm *mocks.ChunkManager) *[]string {
		var mu sync.Mutex
		removed := make([]string, 0)
		cm.EXPECT().Remove(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, file string) error {
			mu.Lock()
			defer mu.Unlock()
			removed = append(removed, file)
			return nil
		}).Maybe()
		return &removed
	}

	t.Run("removes files meta does not account for", func(t *testing.T) {
		unblocked := mockey.Mock((*snapshot.SnapshotMeta).IsBuildIDGCBlocked).Return(false).Build()
		defer unblocked.UnPatch()
		cm := mocks.NewChunkManager(t)
		cm.EXPECT().RootPath().Return("root")
		cm.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(walk(map[string]time.Time{
			"root/index_v1/100/200/300/2000/2/file1": old,        // recorded key: keep
			"root/index_v1/100/200/300/2000/2/stale": old,        // finished build, unrecorded file: remove
			"root/index_v1/100/200/300/2000/1/file1": old,        // earlier attempt of a finished build: remove
			"root/index_v1/100/200/300/2001/2/part":  old,        // build still running: keep
			"root/index_v1/100/200/300/2002/2/part":  old,        // aborted build whose record still exists: keep for now
			"root/index_v1/100/200/300/2003/2/part":  old,        // no record at all: remove
			"root/index_v1/100/200/300/2003/2/young": time.Now(), // may still be uploading: keep
			"root/index_v1/not/a/valid/path":         old,        // unparsable: skip
		}))
		removed := collectRemoved(cm)

		gc := NewTestGarbageCollector(newMeta(t), nil, GcOption{Cli: cm, MissingTolerance: time.Hour})
		gc.recycleUnusedIndexFilesV1(context.TODO())

		assert.ElementsMatch(t, []string{
			"root/index_v1/100/200/300/2000/2/stale",
			"root/index_v1/100/200/300/2000/1/file1",
			"root/index_v1/100/200/300/2003/2/part",
		}, *removed)
	})

	t.Run("build of a segment still being restored is kept", func(t *testing.T) {
		unblocked := mockey.Mock((*snapshot.SnapshotMeta).IsBuildIDGCBlocked).Return(false).Build()
		defer unblocked.UnPatch()
		m := newMeta(t)
		// A snapshot restore pre-registers its target segment as Importing and
		// only writes the SegmentIndex once every file has been copied.
		m.Segments.SetSegment(301, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 301, CollectionID: collID, PartitionID: partID,
			State: commonpb.SegmentState_Importing, IsImporting: true,
		}))
		m.Segments.SetSegment(302, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 302, CollectionID: collID, PartitionID: partID, State: commonpb.SegmentState_Flushed,
		}))
		cm := mocks.NewChunkManager(t)
		cm.EXPECT().RootPath().Return("root")
		cm.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(walk(map[string]time.Time{
			"root/index_v1/100/200/301/2004/1/part": old, // restore in progress, no record yet: keep
			"root/index_v1/100/200/302/2005/1/part": old, // live segment, no record: remove
		}))
		removed := collectRemoved(cm)

		gc := NewTestGarbageCollector(m, nil, GcOption{Cli: cm, MissingTolerance: time.Hour})
		gc.recycleUnusedIndexFilesV1(context.TODO())
		assert.ElementsMatch(t, []string{"root/index_v1/100/200/302/2005/1/part"}, *removed)
	})

	t.Run("interleaved builds are each decided correctly", func(t *testing.T) {
		unblocked := mockey.Mock((*snapshot.SnapshotMeta).IsBuildIDGCBlocked).Return(false).Build()
		defer unblocked.UnPatch()
		// Listing order is not guaranteed to keep a build's keys together; a
		// build seen again after another one must get the same decision.
		files := []string{
			"root/index_v1/100/200/300/2000/2/stale",
			"root/index_v1/100/200/300/2003/2/part",
			"root/index_v1/100/200/300/2000/2/file1",
			"root/index_v1/100/200/300/2003/2/part2",
			"root/index_v1/100/200/300/2000/1/file1",
		}
		cm := mocks.NewChunkManager(t)
		cm.EXPECT().RootPath().Return("root")
		cm.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, _ string, _ bool, fn storage.ChunkObjectWalkFunc) error {
				for _, file := range files {
					fn(&storage.ChunkObjectInfo{FilePath: file, ModifyTime: old})
				}
				return nil
			})
		removed := collectRemoved(cm)

		gc := NewTestGarbageCollector(newMeta(t), nil, GcOption{Cli: cm, MissingTolerance: time.Hour})
		gc.recycleUnusedIndexFilesV1(context.TODO())
		assert.ElementsMatch(t, []string{
			"root/index_v1/100/200/300/2000/2/stale",
			"root/index_v1/100/200/300/2003/2/part",
			"root/index_v1/100/200/300/2003/2/part2",
			"root/index_v1/100/200/300/2000/1/file1",
		}, *removed)
	})

	t.Run("files of a dropped segment are left to dropped-segment GC", func(t *testing.T) {
		unblocked := mockey.Mock((*snapshot.SnapshotMeta).IsBuildIDGCBlocked).Return(false).Build()
		defer unblocked.UnPatch()
		m := newMeta(t)
		// While the segment row survives, its files belong to
		// recycleDroppedSegment and to the cleanup plan of a rejected copy
		// task; the orphan scan only takes over once the row is gone.
		m.Segments.SetSegment(304, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 304, CollectionID: collID, PartitionID: partID, State: commonpb.SegmentState_Dropped,
		}))
		cm := mocks.NewChunkManager(t)
		cm.EXPECT().RootPath().Return("root")
		cm.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(walk(map[string]time.Time{
			"root/index_v1/100/200/304/2008/1/part": old, // dropped segment still in meta: keep
			"root/index_v1/100/200/305/2009/1/part": old, // segment row already gone: remove
		}))
		removed := collectRemoved(cm)

		gc := NewTestGarbageCollector(m, nil, GcOption{Cli: cm, MissingTolerance: time.Hour})
		gc.recycleUnusedIndexFilesV1(context.TODO())
		assert.ElementsMatch(t, []string{"root/index_v1/100/200/305/2009/1/part"}, *removed)
	})

	t.Run("snapshot protected build is kept", func(t *testing.T) {
		blocked := mockey.Mock((*snapshot.SnapshotMeta).IsBuildIDGCBlocked).To(func(_ *snapshot.SnapshotMeta, collectionID, buildID int64) bool {
			return collectionID == collID && buildID == 2003
		}).Build()
		defer blocked.UnPatch()
		cm := mocks.NewChunkManager(t)
		cm.EXPECT().RootPath().Return("root")
		cm.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(walk(map[string]time.Time{
			"root/index_v1/100/200/300/2003/2/part": old,
		}))
		removed := collectRemoved(cm)

		gc := NewTestGarbageCollector(newMeta(t), nil, GcOption{Cli: cm, MissingTolerance: time.Hour})
		gc.recycleUnusedIndexFilesV1(context.TODO())
		assert.Empty(t, *removed)
	})

	t.Run("remove and walk failures are tolerated", func(t *testing.T) {
		unblocked := mockey.Mock((*snapshot.SnapshotMeta).IsBuildIDGCBlocked).Return(false).Build()
		defer unblocked.UnPatch()
		cm := mocks.NewChunkManager(t)
		cm.EXPECT().RootPath().Return("root")
		cm.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, _ string, _ bool, fn storage.ChunkObjectWalkFunc) error {
				fn(&storage.ChunkObjectInfo{FilePath: "root/index_v1/100/200/300/2003/2/part", ModifyTime: old})
				return errors.New("list error")
			})
		cm.EXPECT().Remove(mock.Anything, mock.Anything).Return(errors.New("remove error"))

		gc := NewTestGarbageCollector(newMeta(t), nil, GcOption{Cli: cm, MissingTolerance: time.Hour})
		gc.recycleUnusedIndexFilesV1(context.TODO())
	})
}

func TestGarbageCollector_clearETCD(t *testing.T) {
	catalog := catalogmocks.NewDataCoordCatalog(t)
	channelExists := mockey.Mock((*catalogmocks.DataCoordCatalog).ChannelExists).Return(true, nil).Build()
	defer channelExists.UnPatch()
	catalog.On("DropChannelCheckpoint",
		mock.Anything,
		mock.Anything,
	).Return(nil).Maybe()
	catalog.On("CreateSegmentIndex",
		mock.Anything,
		mock.Anything,
	).Return(nil)
	catalog.On("AlterSegmentIndexes",
		mock.Anything,
		mock.Anything,
	).Return(nil)
	catalog.On("DropSegment",
		mock.Anything,
		mock.Anything,
	).Return(nil)
	catalog.On("DropSegmentIndex",
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
		mock.Anything,
	).Return(nil).Maybe()

	channelCPs := meta.NewChannelCps()
	channelCPs.Checkpoints["dmlChannel"] = &msgpb.MsgPosition{
		Timestamp: 1000,
	}

	segments := map[UniqueID]*meta.SegmentInfo{
		meta.SegID: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:            meta.SegID,
				CollectionID:  meta.CollID,
				PartitionID:   meta.PartID,
				InsertChannel: "dmlChannel",
				NumOfRows:     5000,
				State:         commonpb.SegmentState_Dropped,
				MaxRowNum:     65536,
				DroppedAt:     0,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 900,
				},
				Binlogs: []*datapb.FieldBinlog{
					{
						FieldID: 1,
						Binlogs: []*datapb.Binlog{
							{
								LogPath: "log1",
								LogSize: 1024,
							},
						},
					},
					{
						FieldID: 2,
						Binlogs: []*datapb.Binlog{
							{
								LogPath: "log2",
								LogSize: 1024,
							},
						},
					},
				},
				Deltalogs: []*datapb.FieldBinlog{
					{
						FieldID: 1,
						Binlogs: []*datapb.Binlog{
							{
								LogPath: "del_log1",
								LogSize: 1024,
							},
						},
					},
					{
						FieldID: 2,
						Binlogs: []*datapb.Binlog{
							{
								LogPath: "del_log2",
								LogSize: 1024,
							},
						},
					},
				},
				Statslogs: []*datapb.FieldBinlog{
					{
						FieldID: 1,
						Binlogs: []*datapb.Binlog{
							{
								LogPath: "stats_log1",
								LogSize: 1024,
							},
						},
					},
				},
			},
		},
		meta.SegID + 1: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:            meta.SegID + 1,
				CollectionID:  meta.CollID,
				PartitionID:   meta.PartID,
				InsertChannel: "dmlChannel",
				NumOfRows:     5000,
				State:         commonpb.SegmentState_Dropped,
				MaxRowNum:     65536,
				DroppedAt:     0,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 900,
				},
			},
		},
		meta.SegID + 2: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:            meta.SegID + 2,
				CollectionID:  meta.CollID,
				PartitionID:   meta.PartID,
				InsertChannel: "dmlChannel",
				NumOfRows:     10000,
				State:         commonpb.SegmentState_Dropped,
				MaxRowNum:     65536,
				DroppedAt:     10,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 900,
				},
				CompactionFrom: []int64{meta.SegID, meta.SegID + 1},
			},
		},
		meta.SegID + 3: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:            meta.SegID + 3,
				CollectionID:  meta.CollID,
				PartitionID:   meta.PartID,
				InsertChannel: "dmlChannel",
				NumOfRows:     2000,
				State:         commonpb.SegmentState_Dropped,
				MaxRowNum:     65536,
				DroppedAt:     10,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 900,
				},
				CompactionFrom: nil,
			},
		},
		meta.SegID + 4: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:            meta.SegID + 4,
				CollectionID:  meta.CollID,
				PartitionID:   meta.PartID,
				InsertChannel: "dmlChannel",
				NumOfRows:     12000,
				State:         commonpb.SegmentState_Flushed,
				MaxRowNum:     65536,
				DroppedAt:     10,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 900,
				},
				CompactionFrom: []int64{meta.SegID + 2, meta.SegID + 3},
			},
		},
		meta.SegID + 5: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:             meta.SegID + 5,
				CollectionID:   meta.CollID,
				PartitionID:    meta.PartID,
				InsertChannel:  "dmlChannel",
				NumOfRows:      2000,
				State:          commonpb.SegmentState_Dropped,
				MaxRowNum:      65535,
				DroppedAt:      0,
				CompactionFrom: nil,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 1200,
				},
			},
		},
		meta.SegID + 6: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:             meta.SegID + 6,
				CollectionID:   meta.CollID,
				PartitionID:    meta.PartID,
				InsertChannel:  "dmlChannel",
				NumOfRows:      2000,
				State:          commonpb.SegmentState_Dropped,
				MaxRowNum:      65535,
				DroppedAt:      uint64(time.Now().Add(time.Hour).UnixNano()),
				CompactionFrom: nil,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 900,
				},
				Compacted: true,
			},
		},
		// compacted and child is GCed, dml pos is big than channel cp
		meta.SegID + 7: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:             meta.SegID + 7,
				CollectionID:   meta.CollID,
				PartitionID:    meta.PartID,
				InsertChannel:  "dmlChannel",
				NumOfRows:      2000,
				State:          commonpb.SegmentState_Dropped,
				MaxRowNum:      65535,
				DroppedAt:      0,
				CompactionFrom: nil,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 1200,
				},
				Compacted: true,
			},
		},
	}

	collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
	collections.Insert(meta.CollID, &meta.CollectionInfo{
		ID: meta.CollID,
		Schema: &schemapb.CollectionSchema{
			Name:        "",
			Description: "",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      meta.FieldID,
					Name:         "",
					IsPrimaryKey: false,
					Description:  "",
					DataType:     schemapb.DataType_FloatVector,
					TypeParams:   nil,
					IndexParams:  nil,
					AutoID:       false,
					State:        0,
				},
			},
		},
		Partitions:     nil,
		StartPositions: nil,
		Properties:     nil,
	})

	segIndexes := typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[UniqueID, *model.SegmentIndex]]()
	segIdx0 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx0.Insert(meta.IndexID, &model.SegmentIndex{
		SegmentID:           meta.SegID,
		CollectionID:        meta.CollID,
		PartitionID:         meta.PartID,
		NumRows:             5000,
		IndexID:             meta.IndexID,
		BuildID:             meta.BuildID,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       []string{"file1", "file2"},
		IndexSerializedSize: 1024,
		WriteHandoff:        false,
	})
	segIdx1 := typeutil.NewConcurrentMap[UniqueID, *model.SegmentIndex]()
	segIdx1.Insert(meta.IndexID, &model.SegmentIndex{
		SegmentID:           meta.SegID + 1,
		CollectionID:        meta.CollID,
		PartitionID:         meta.PartID,
		NumRows:             5000,
		IndexID:             meta.IndexID,
		BuildID:             meta.BuildID + 1,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       []string{"file3", "file4"},
		IndexSerializedSize: 1024,
		WriteHandoff:        false,
	})
	segIndexes.Insert(meta.SegID, segIdx0)
	segIndexes.Insert(meta.SegID+1, segIdx1)
	im := &index.IndexMeta{
		KeyLock:          lock.NewKeyLock[UniqueID](),
		Catalog:          catalog,
		SegmentIndexes:   segIndexes,
		SegmentBuildInfo: index.NewSegmentIndexBuildInfo(),
		Indexes: map[UniqueID]map[UniqueID]*model.Index{
			meta.CollID: {
				meta.IndexID: {
					TenantID:        "",
					CollectionID:    meta.CollID,
					FieldID:         meta.FieldID,
					IndexID:         meta.IndexID,
					IndexName:       meta.IndexName,
					IsDeleted:       false,
					CreateTime:      0,
					TypeParams:      nil,
					IndexParams:     nil,
					IsAutoIndex:     false,
					UserIndexParams: nil,
				},
			},
		},
	}
	sm := &snapshot.SnapshotMeta{}
	m := &meta.Meta{
		Catalog:    catalog,
		ChannelCPs: channelCPs,
		Segments:   meta.NewSegmentsInfo(),

		Collections:          collections,
		IndexCatalog:         im,
		CompactionProtection: sm,
	}

	im.SegmentBuildInfo.Add(&model.SegmentIndex{
		SegmentID:           meta.SegID,
		CollectionID:        meta.CollID,
		PartitionID:         meta.PartID,
		NumRows:             5000,
		IndexID:             meta.IndexID,
		BuildID:             meta.BuildID,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       []string{"file1", "file2"},
		IndexSerializedSize: 1024,
		WriteHandoff:        false,
	})

	im.SegmentBuildInfo.Add(&model.SegmentIndex{
		SegmentID:           meta.SegID + 1,
		CollectionID:        meta.CollID,
		PartitionID:         meta.PartID,
		NumRows:             5000,
		IndexID:             meta.IndexID,
		BuildID:             meta.BuildID + 1,
		NodeID:              0,
		IndexVersion:        1,
		IndexState:          commonpb.IndexState_Finished,
		FailReason:          "",
		IsDeleted:           false,
		CreatedUTCTime:      0,
		IndexFileKeys:       []string{"file3", "file4"},
		IndexSerializedSize: 1024,
		WriteHandoff:        false,
	})

	for id, segment := range segments {
		m.Segments.SetSegment(id, segment)
	}

	for segID, segment := range map[UniqueID]*meta.SegmentInfo{
		meta.SegID: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:            meta.SegID,
				CollectionID:  meta.CollID,
				PartitionID:   meta.PartID,
				InsertChannel: "dmlChannel",
				NumOfRows:     5000,
				State:         commonpb.SegmentState_Dropped,
				MaxRowNum:     65536,
				DroppedAt:     0,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 900,
				},
				Binlogs: []*datapb.FieldBinlog{
					{
						FieldID: 1,
						Binlogs: []*datapb.Binlog{
							{
								LogPath: "log1",
								LogSize: 1024,
							},
						},
					},
					{
						FieldID: 2,
						Binlogs: []*datapb.Binlog{
							{
								LogPath: "log2",
								LogSize: 1024,
							},
						},
					},
				},
				Deltalogs: []*datapb.FieldBinlog{
					{
						FieldID: 1,
						Binlogs: []*datapb.Binlog{
							{
								LogPath: "del_log1",
								LogSize: 1024,
							},
						},
					},
					{
						FieldID: 2,
						Binlogs: []*datapb.Binlog{
							{
								LogPath: "del_log2",
								LogSize: 1024,
							},
						},
					},
				},
				Statslogs: []*datapb.FieldBinlog{
					{
						FieldID: 1,
						Binlogs: []*datapb.Binlog{
							{
								LogPath: "stats_log1",
								LogSize: 1024,
							},
						},
					},
				},
			},
		},
		meta.SegID + 1: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:            meta.SegID + 1,
				CollectionID:  meta.CollID,
				PartitionID:   meta.PartID,
				InsertChannel: "dmlChannel",
				NumOfRows:     5000,
				State:         commonpb.SegmentState_Dropped,
				MaxRowNum:     65536,
				DroppedAt:     0,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 900,
				},
			},
		},
		meta.SegID + 2: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:            meta.SegID + 2,
				CollectionID:  meta.CollID,
				PartitionID:   meta.PartID,
				InsertChannel: "dmlChannel",
				NumOfRows:     10000,
				State:         commonpb.SegmentState_Dropped,
				MaxRowNum:     65536,
				DroppedAt:     10,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 900,
				},
				CompactionFrom: []int64{meta.SegID, meta.SegID + 1},
			},
		},
		meta.SegID + 3: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:            meta.SegID + 3,
				CollectionID:  meta.CollID,
				PartitionID:   meta.PartID,
				InsertChannel: "dmlChannel",
				NumOfRows:     2000,
				State:         commonpb.SegmentState_Dropped,
				MaxRowNum:     65536,
				DroppedAt:     10,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 900,
				},
				CompactionFrom: nil,
			},
		},
		meta.SegID + 4: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:            meta.SegID + 4,
				CollectionID:  meta.CollID,
				PartitionID:   meta.PartID,
				InsertChannel: "dmlChannel",
				NumOfRows:     12000,
				State:         commonpb.SegmentState_Flushed,
				MaxRowNum:     65536,
				DroppedAt:     10,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 900,
				},
				CompactionFrom: []int64{meta.SegID + 2, meta.SegID + 3},
			},
		},
		meta.SegID + 5: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:             meta.SegID + 5,
				CollectionID:   meta.CollID,
				PartitionID:    meta.PartID,
				InsertChannel:  "dmlChannel",
				NumOfRows:      2000,
				State:          commonpb.SegmentState_Dropped,
				MaxRowNum:      65535,
				DroppedAt:      0,
				CompactionFrom: nil,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 1200,
				},
			},
		},
		// cannot dropped for not expired.
		meta.SegID + 6: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:             meta.SegID + 6,
				CollectionID:   meta.CollID,
				PartitionID:    meta.PartID,
				InsertChannel:  "dmlChannel",
				NumOfRows:      2000,
				State:          commonpb.SegmentState_Dropped,
				MaxRowNum:      65535,
				DroppedAt:      uint64(time.Now().Add(time.Hour).UnixNano()),
				CompactionFrom: nil,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 900,
				},
				Compacted: true,
			},
		},
		// compacted and child is GCed, dml pos is big than channel cp
		meta.SegID + 7: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:             meta.SegID + 7,
				CollectionID:   meta.CollID,
				PartitionID:    meta.PartID,
				InsertChannel:  "dmlChannel",
				NumOfRows:      2000,
				State:          commonpb.SegmentState_Dropped,
				MaxRowNum:      65535,
				DroppedAt:      0,
				CompactionFrom: nil,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 1200,
				},
				Compacted: true,
			},
		},
		// can be dropped for expired and compacted
		meta.SegID + 8: {
			SegmentInfo: &datapb.SegmentInfo{
				ID:             meta.SegID + 8,
				CollectionID:   meta.CollID,
				PartitionID:    meta.PartID,
				InsertChannel:  "dmlChannel",
				NumOfRows:      2000,
				State:          commonpb.SegmentState_Dropped,
				MaxRowNum:      65535,
				DroppedAt:      uint64(time.Now().Add(-7 * 24 * time.Hour).UnixNano()),
				CompactionFrom: nil,
				DmlPosition: &msgpb.MsgPosition{
					Timestamp: 900,
				},
				Compacted: true,
			},
		},
	} {
		m.Segments.SetSegment(segID, segment)
	}

	cm := &mocks.ChunkManager{}
	cm.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
	cm.EXPECT().RootPath().Return("").Maybe()
	signal := make(chan gcCmd)
	gc := NewTestGarbageCollector(
		m,
		meta.NewMockHandlerWithMeta(m),
		GcTestDomainOption(&snapshot.SnapshotTestMetas{IndexMeta: im, SnapshotMeta: sm}, GcOption{
			Cli:           cm,
			DropTolerance: 1,
		}))
	// Snapshot layer transparent: no segment is blocked.
	mockIsSegBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsSegmentGCBlocked).Return(false).Build()
	defer mockIsSegBlocked.UnPatch()
	gc.RecycleDroppedSegments(context.TODO(), signal)

	/*
		A    B
		 \   /
		   C	D
		    \  /
		      E

		E: flushed, not indexed, should not be GCed
		D: dropped, not indexed, should not be GCed, since E is not GCed
		C: dropped, not indexed, should not be GCed, since E is not GCed
		A: dropped, indexed, should not be GCed, since C is not indexed
		B: dropped, indexed, should not be GCed, since C is not indexed

		F: dropped, compcated is false, should not be GCed, since dml position is larger than channel cp
		G: dropped, compacted is true, missing child info, should be GCed since dml pos is less than channel cp, FAST GC do not wait drop tolerance
		H: dropped, compacted is true, missing child info, should not be GCed since dml pos is larger than channel cp

		conclusion: only G is GCed.
	*/
	segA := gc.Meta.GetSegment(context.TODO(), meta.SegID)
	assert.NotNil(t, segA)
	segB := gc.Meta.GetSegment(context.TODO(), meta.SegID+1)
	assert.NotNil(t, segB)
	segC := gc.Meta.GetSegment(context.TODO(), meta.SegID+2)
	assert.NotNil(t, segC)
	segD := gc.Meta.GetSegment(context.TODO(), meta.SegID+3)
	assert.NotNil(t, segD)
	segE := gc.Meta.GetSegment(context.TODO(), meta.SegID+4)
	assert.NotNil(t, segE)
	segF := gc.Meta.GetSegment(context.TODO(), meta.SegID+5)
	assert.NotNil(t, segF)
	segG := gc.Meta.GetSegment(context.TODO(), meta.SegID+6)
	assert.NotNil(t, segG)
	segH := gc.Meta.GetSegment(context.TODO(), meta.SegID+7)
	assert.NotNil(t, segH)
	segG = gc.Meta.GetSegment(context.TODO(), meta.SegID+8)
	assert.Nil(t, segG)
	err := im.AddSegmentIndex(context.TODO(), &model.SegmentIndex{
		SegmentID:    meta.SegID + 4,
		CollectionID: meta.CollID,
		PartitionID:  meta.PartID,
		NumRows:      12000,
		IndexID:      meta.IndexID,
		BuildID:      meta.BuildID + 4,
	})
	assert.NoError(t, err)

	err = im.FinishTask(&workerpb.IndexTaskInfo{
		BuildID:        meta.BuildID + 4,
		State:          commonpb.IndexState_Finished,
		IndexFileKeys:  []string{"file1", "file2", "file3", "file4"},
		SerializedSize: 10240,
		FailReason:     "",
	})
	assert.NoError(t, err)

	gc.RecycleDroppedSegments(context.TODO(), signal)
	/*

		A: processed prior to C, C is not GCed yet and C is not indexed, A is not GCed in this turn
		B: processed prior to C, C is not GCed yet and C is not indexed, B is not GCed in this turn

		E: flushed, indexed, should not be GCed
		C: dropped, not indexed, should be GCed since E is indexed
		D: dropped, not indexed, should be GCed since E is indexed
	*/

	segC = gc.Meta.GetSegment(context.TODO(), meta.SegID+2)
	assert.Nil(t, segC)
	segD = gc.Meta.GetSegment(context.TODO(), meta.SegID+3)
	assert.Nil(t, segD)

	gc.RecycleDroppedSegments(context.TODO(), signal)
	/*
		A: compacted became false due to C is GCed already, A should be GCed since dropTolernace is meet
		B: compacted became false due to C is GCed already, B should be GCed since dropTolerance is meet
	*/
	segA = gc.Meta.GetSegment(context.TODO(), meta.SegID)
	assert.Nil(t, segA)
	segB = gc.Meta.GetSegment(context.TODO(), meta.SegID+1)
	assert.Nil(t, segB)
}

func TestGarbageCollector_recycleChannelMeta(t *testing.T) {
	catalog := catalogmocks.NewDataCoordCatalog(t)

	m := &meta.Meta{
		Catalog:     catalog,
		ChannelCPs:  meta.NewChannelCps(),
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
	}
	m.Collections.Insert(123, &meta.CollectionInfo{ID: 123})
	m.Collections.Insert(124, &meta.CollectionInfo{ID: 124})

	m.ChannelCPs.Checkpoints = map[string]*msgpb.MsgPosition{
		"cluster-id-rootcoord-dm_0_123v0": nil,
		"cluster-id-rootcoord-dm_1_123v0": nil,
		"cluster-id-rootcoord-dm_0_124v0": nil,
	}

	broker := broker2.NewMockBroker(t)
	broker.EXPECT().HasCollection(mock.Anything, mock.Anything).Return(true, nil).Twice()

	gc := NewTestGarbageCollector(m, meta.NewMockHandlerWithMeta(m), GcOption{Broker: broker})

	t.Run("list channel cp fail", func(t *testing.T) {
		catalog.EXPECT().ListChannelCheckpoint(mock.Anything).Return(nil, errors.New("mock error")).Once()
		gc.recycleChannelCPMeta(context.TODO(), nil)
		assert.Equal(t, 3, len(m.ChannelCPs.Checkpoints))
	})

	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).Unset()
	catalog.EXPECT().ListChannelCheckpoint(mock.Anything).Return(map[string]*msgpb.MsgPosition{
		"cluster-id-rootcoord-dm_0_123v0":                   nil,
		"cluster-id-rootcoord-dm_1_123v0":                   nil,
		"cluster-id-rootcoord-dm_0_invalidedCollectionIDv0": nil,
		"cluster-id-rootcoord-dm_0_124v0":                   nil,
	}, nil).Times(4)

	catalog.EXPECT().GcConfirm(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(ctx context.Context, collectionID int64, i2 int64) bool {
			return collectionID == 123
		}).Maybe()

	t.Run("skip drop channel due to collection is available", func(t *testing.T) {
		gc.recycleChannelCPMeta(context.TODO(), nil)
		assert.Equal(t, 3, len(m.ChannelCPs.Checkpoints))
	})

	broker.EXPECT().HasCollection(mock.Anything, mock.Anything).Return(false, nil).Times(6)
	t.Run("drop collection meta fail keeps channel cp", func(t *testing.T) {
		catalog.EXPECT().DropSegmentChangeGroups(mock.Anything, int64(123)).Return(errors.New("mock error")).Once()
		gc.recycleChannelCPMeta(context.TODO(), nil)
		assert.Equal(t, 3, len(m.ChannelCPs.Checkpoints))
		assert.True(t, m.Collections.Contain(123))
	})

	t.Run("drop channel cp fail", func(t *testing.T) {
		catalog.EXPECT().DropSegmentChangeGroups(mock.Anything, int64(123)).Return(nil).Once()
		catalog.EXPECT().DropChannelCheckpoint(mock.Anything, mock.Anything).Return(errors.New("mock error")).Twice()
		gc.recycleChannelCPMeta(context.TODO(), nil)
		assert.Equal(t, 3, len(m.ChannelCPs.Checkpoints))
	})

	t.Run("channel cp gc ok", func(t *testing.T) {
		catalog.EXPECT().DropSegmentChangeGroups(mock.Anything, int64(123)).Return(nil).Once()
		catalog.EXPECT().DropChannelCheckpoint(mock.Anything, mock.Anything).Return(nil).Twice()
		gc.recycleChannelCPMeta(context.TODO(), nil)
		assert.Equal(t, 1, len(m.ChannelCPs.Checkpoints))
		// Only the collection whose segments are all recycled leaves the cache.
		assert.False(t, m.Collections.Contain(123))
		assert.True(t, m.Collections.Contain(124))
	})
}

func TestGarbageCollector_recycleDroppedChannelFlags(t *testing.T) {
	catalog := catalogmocks.NewDataCoordCatalog(t)
	m := &meta.Meta{Catalog: catalog}
	gc := NewTestGarbageCollector(m, meta.NewMockHandlerWithMeta(m), GcOption{CheckInterval: time.Millisecond})

	// A failed sweep is retried; the sweep stops after the first success.
	catalog.EXPECT().RemoveDroppedChannelFlags(mock.Anything).Return(0, errors.New("mock error")).Once()
	catalog.EXPECT().RemoveDroppedChannelFlags(mock.Anything).Return(2, nil).Once()
	gc.recycleDroppedChannelFlags(context.TODO())
}

func TestGarbageCollector_removeObjectPool(t *testing.T) {
	paramtable.Init()
	cm := mocks.NewChunkManager(t)
	gc := NewTestGarbageCollector(
		nil,
		nil,
		GcOption{
			Cli:           cm,
			DropTolerance: 1,
		})
	logs := make(map[string]struct{})
	for i := 0; i < 50; i++ {
		logs[fmt.Sprintf("log%d", i)] = struct{}{}
	}

	t.Run("success", func(t *testing.T) {
		call := cm.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil)
		defer call.Unset()
		b := gc.RemoveObjectFiles(context.TODO(), logs)
		assert.NoError(t, b)
	})

	t.Run("oss not found error", func(t *testing.T) {
		call := cm.EXPECT().Remove(mock.Anything, mock.Anything).Return(merr.WrapErrIoKeyNotFound("not found"))
		defer call.Unset()
		b := gc.RemoveObjectFiles(context.TODO(), logs)
		assert.NoError(t, b)
	})

	t.Run("oss server error", func(t *testing.T) {
		call := cm.EXPECT().Remove(mock.Anything, mock.Anything).Return(merr.WrapErrIoFailed("server error", errors.New("err")))
		defer call.Unset()
		b := gc.RemoveObjectFiles(context.TODO(), logs)
		assert.Error(t, b)
	})

	t.Run("other type error", func(t *testing.T) {
		call := cm.EXPECT().Remove(mock.Anything, mock.Anything).Return(errors.New("other error"))
		defer call.Unset()
		b := gc.RemoveObjectFiles(context.TODO(), logs)
		assert.Error(t, b)
	})
}

type GarbageCollectorSuite struct {
	suite.Suite

	bucketName string
	rootPath   string

	cli     *storage.RemoteChunkManager
	inserts []string
	stats   []string
	delta   []string
	others  []string

	meta *meta.Meta
	dm   *snapshot.SnapshotTestMetas
}

func (s *GarbageCollectorSuite) SetupTest() {
	s.bucketName = `datacoord-ut` + strings.ToLower(funcutil.RandomString(8))
	s.rootPath = `gc` + funcutil.RandomString(8)

	var err error
	s.cli, s.inserts, s.stats, s.delta, s.others, err = initUtOSSEnv(s.bucketName, s.rootPath, 4)
	s.Require().NoError(err)

	s.meta, s.dm, err = newMemoryMetaWithSnapshot(s.T())
	s.Require().NoError(err)
}

func (s *GarbageCollectorSuite) TearDownTest() {
	cleanupOSS(s.cli, s.bucketName, s.rootPath)
}

func (s *GarbageCollectorSuite) TestPauseResume() {
	s.Run("not_enabled", func() {
		gc := NewTestGarbageCollector(s.meta, meta.NewMockHandler(), GcTestDomainOption(s.dm, GcOption{
			Cli:              s.cli,
			Enabled:          false,
			CheckInterval:    time.Millisecond * 10,
			ScanInterval:     time.Hour * 24 * 7,
			MissingTolerance: time.Hour * 24,
			DropTolerance:    time.Hour * 24,
		}))

		gc.Start()
		defer gc.Close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		err := gc.Pause(ctx, -1, "", time.Second)
		s.NoError(err)

		err = gc.Resume(ctx, -1, "")
		s.Error(err)
	})

	s.Run("pause_then_resume", func() {
		gc := NewTestGarbageCollector(s.meta, meta.NewMockHandler(), GcTestDomainOption(s.dm, GcOption{
			Cli:              s.cli,
			Enabled:          true,
			CheckInterval:    time.Millisecond * 10,
			ScanInterval:     time.Hour * 7 * 24,
			MissingTolerance: time.Hour * 24,
			DropTolerance:    time.Hour * 24,
		}))

		gc.Start()
		defer gc.Close()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		err := gc.Pause(ctx, -1, "", time.Minute)
		s.NoError(err)

		s.NotZero(gc.pauseUntil.PauseUntil())

		err = gc.Resume(ctx, -1, "")
		s.NoError(err)

		s.Zero(gc.pauseUntil.PauseUntil())
	})

	s.Run("pause_before_until", func() {
		gc := NewTestGarbageCollector(s.meta, meta.NewMockHandler(), GcTestDomainOption(s.dm, GcOption{
			Cli:              s.cli,
			Enabled:          true,
			CheckInterval:    time.Millisecond * 10,
			ScanInterval:     time.Hour * 7 * 24,
			MissingTolerance: time.Hour * 24,
			DropTolerance:    time.Hour * 24,
		}))

		gc.Start()
		defer gc.Close()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		err := gc.Pause(ctx, -1, "", time.Minute)
		s.NoError(err)

		until := gc.pauseUntil.PauseUntil()
		s.NotZero(until)

		err = gc.Pause(ctx, -1, "", time.Second)
		s.NoError(err)

		second := gc.pauseUntil.PauseUntil()

		s.Equal(until, second)
	})

	s.Run("pause_resume_timeout", func() {
		gc := NewTestGarbageCollector(s.meta, meta.NewMockHandler(), GcTestDomainOption(s.dm, GcOption{
			Cli:              s.cli,
			Enabled:          true,
			CheckInterval:    time.Millisecond * 10,
			ScanInterval:     time.Hour * 7 * 24,
			MissingTolerance: time.Hour * 24,
			DropTolerance:    time.Hour * 24,
		}))

		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		defer cancel()
		err := gc.Pause(ctx, -1, "", time.Minute)
		s.Error(err)

		s.Zero(gc.pauseUntil.PauseUntil())

		err = gc.Resume(ctx, -1, "")
		s.Error(err)

		s.Zero(gc.pauseUntil.PauseUntil())
	})

	s.Run("pause_timeout_after_signal_received", func() {
		gc := NewTestGarbageCollector(s.meta, meta.NewMockHandler(), GcTestDomainOption(s.dm, GcOption{
			Cli:              s.cli,
			Enabled:          true,
			CheckInterval:    time.Hour,
			ScanInterval:     time.Hour * 7 * 24,
			MissingTolerance: time.Hour * 24,
			DropTolerance:    time.Hour * 24,
		}))

		controlDone := make(chan struct{})
		go func() {
			defer close(controlDone)
			gc.startControlLoop(context.Background())
		}()
		defer func() {
			gc.cancel()
			<-controlDone
			gc.Option.removeObjectPool.Release()
		}()

		signalCh := make(chan gcCmd, 1)
		go func() {
			signalCh <- <-gc.controlChannels["meta"]
		}()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		pauseDone := make(chan error, 1)
		go func() {
			pauseDone <- gc.Pause(ctx, -1, "timeout-ticket", time.Minute)
		}()

		// Receiving here means the meta worker already took the signal, so pause()
		// is past the send and parked in the ack wait.
		select {
		case <-signalCh:
		case <-time.After(time.Second * 5):
			s.T().Fatal("pause signal was not delivered to meta worker")
		}

		// Deliberately never close signal.done: canceling only now makes the inner
		// select take its timeout arm, with no dependency on wall-clock ordering.
		cancel()

		err := <-pauseDone
		s.ErrorIs(err, context.Canceled)
		s.Zero(gc.pauseUntil.PauseUntil())
	})

	// Tickets are not unique: the REST route in restful_mgr_routes.go issues every
	// pause with an empty ticket. A failed pause must therefore roll back only its
	// own record -- a ticket-scoped delete would also wipe a concurrent caller's
	// still-valid pause and silently resume GC while that caller believes it is
	// paused.
	s.Run("pause_rollback_preserves_other_empty_ticket_record", func() {
		gc := NewTestGarbageCollector(s.meta, meta.NewMockHandler(), GcTestDomainOption(s.dm, GcOption{
			Cli:              s.cli,
			Enabled:          true,
			CheckInterval:    time.Hour,
			ScanInterval:     time.Hour * 7 * 24,
			MissingTolerance: time.Hour * 24,
			DropTolerance:    time.Hour * 24,
		}))

		controlDone := make(chan struct{})
		go func() {
			defer close(controlDone)
			gc.startControlLoop(context.Background())
		}()
		defer func() {
			gc.cancel()
			<-controlDone
			gc.Option.removeObjectPool.Release()
		}()

		metaCh := gc.controlChannels["meta"]
		secondSignal := make(chan struct{})
		go func() {
			// Ack the first pause so it completes.
			cmd := <-metaCh
			close(cmd.done)
			// Take the second pause's signal but never ack it, parking pause() in
			// the inner ack wait so its rollback path is the one exercised.
			<-metaCh
			close(secondSignal)
		}()

		// First caller: a successful global pause with an empty ticket.
		s.NoError(gc.Pause(context.Background(), -1, "", time.Minute))
		firstUntil := gc.pauseUntil.PauseUntil()
		s.NotZero(firstUntil)

		// Second caller: same empty ticket, canceled while waiting for the ack.
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		pauseDone := make(chan error, 1)
		go func() {
			pauseDone <- gc.Pause(ctx, -1, "", time.Minute)
		}()

		select {
		case <-secondSignal:
		case <-time.After(time.Second * 5):
			s.T().Fatal("second pause signal was not delivered to meta worker")
		}
		cancel()
		s.ErrorIs(<-pauseDone, context.Canceled)

		// The first caller's pause must survive the second caller's rollback.
		s.Equal(firstUntil, gc.pauseUntil.PauseUntil())
	})

	s.Run("pause_collection", func() {
		gc := NewTestGarbageCollector(s.meta, meta.NewMockHandler(), GcTestDomainOption(s.dm, GcOption{
			Cli:              s.cli,
			Enabled:          true,
			CheckInterval:    time.Millisecond * 10,
			ScanInterval:     time.Hour * 7 * 24,
			MissingTolerance: time.Hour * 24,
			DropTolerance:    time.Hour * 24,
		}))

		gc.Start()
		defer gc.Close()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ticket := uuid.NewString()
		err := gc.Pause(ctx, 100, ticket, time.Minute)
		s.NoError(err)

		until, has := gc.pausedCollection.Get(100)
		firstPauseUntil := until.PauseUntil()
		s.True(has)
		s.NotZero(firstPauseUntil)

		ticket2 := uuid.NewString()
		err = gc.Pause(ctx, 100, ticket2, time.Second*30)
		s.NoError(err)

		second, has := gc.pausedCollection.Get(100)
		secondPauseUntil := second.PauseUntil()
		s.True(has)

		s.Equal(firstPauseUntil, secondPauseUntil)

		err = gc.Resume(ctx, 100, ticket2)
		s.NoError(err)

		afterResume, has := gc.pausedCollection.Get(100)
		s.True(has)
		afterUntil := afterResume.PauseUntil()
		s.Equal(firstPauseUntil, afterUntil)

		_ = gc.Resume(ctx, 100, ticket)

		_, has = gc.pausedCollection.Get(100)
		s.False(has)
	})
}

func (s *GarbageCollectorSuite) TestRunRecycleTaskWithPauser() {
	gc := NewTestGarbageCollector(s.meta, meta.NewMockHandler(), GcTestDomainOption(s.dm, GcOption{
		Cli:              s.cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: time.Hour * 24,
		DropTolerance:    time.Hour * 24,
	}))

	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond*2500)
	defer cancel()

	cnt := 0
	gc.runRecycleTaskWithPauser(ctx, "test", time.Second, func(ctx context.Context, signal <-chan gcCmd) {
		cnt++
	})
	s.Equal(cnt, 2)
}

func (s *GarbageCollectorSuite) TestAvoidGCLoadedSegments() {
	handler := meta.NewNMockHandler(s.T())
	handler.EXPECT().ListLoadedSegments(mock.Anything).Return([]int64{1}, nil).Once()
	gc := NewTestGarbageCollector(s.meta, handler, GcTestDomainOption(s.dm, GcOption{
		Cli:              s.cli,
		Enabled:          true,
		CheckInterval:    time.Millisecond * 10,
		ScanInterval:     time.Hour * 7 * 24,
		MissingTolerance: time.Hour * 24,
		DropTolerance:    time.Hour * 24,
	}))

	s.meta.AddSegment(context.TODO(), &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:        1,
			State:     commonpb.SegmentState_Dropped,
			DroppedAt: 0,
		},
	})

	signal := make(chan gcCmd)
	gc.RecycleDroppedSegments(context.TODO(), signal)
	seg := s.meta.GetSegment(context.TODO(), 1)
	s.NotNil(seg)
}

func TestGarbageCollector(t *testing.T) {
	suite.Run(t, new(GarbageCollectorSuite))
}

func TestGarbageCollector_recycleDroppedSegments_NoIndexCollection(t *testing.T) {
	const (
		collectionID    = int64(100)
		indexID         = int64(200)
		parentSegmentID = int64(1000)
		childSegmentID  = int64(1001)
		channelName     = "no-index-channel"
	)

	tests := []struct {
		name    string
		indexes map[UniqueID]map[UniqueID]*model.Index
	}{
		{
			name:    "without index definitions",
			indexes: make(map[UniqueID]map[UniqueID]*model.Index),
		},
		{
			name: "with deleted index definition",
			indexes: map[UniqueID]map[UniqueID]*model.Index{
				collectionID: {
					indexID: {
						CollectionID: collectionID,
						IndexID:      indexID,
						IsDeleted:    true,
					},
				},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			catalog := catalogmocks.NewDataCoordCatalog(t)
			channelExists := mockey.Mock((*catalogmocks.DataCoordCatalog).ChannelExists).Return(false, nil).Build()
			defer channelExists.UnPatch()

			im := &index.IndexMeta{
				Indexes: test.indexes,
			}

			mt := &meta.Meta{
				Catalog:    catalog,
				Segments:   meta.NewSegmentsInfo(),
				ChannelCPs: meta.NewChannelCps(),

				IndexCatalog: im,
			}
			mt.Segments.SetSegment(parentSegmentID, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID:            parentSegmentID,
				CollectionID:  collectionID,
				InsertChannel: channelName,
				State:         commonpb.SegmentState_Dropped,
				DroppedAt:     uint64(time.Now().Add(-time.Hour).UnixNano()),
			}})
			mt.Segments.SetSegment(childSegmentID, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID:             childSegmentID,
				CollectionID:   collectionID,
				InsertChannel:  channelName,
				State:          commonpb.SegmentState_Flushed,
				CompactionFrom: []int64{parentSegmentID},
			}})

			handler := meta.NewNMockHandler(t)
			handler.EXPECT().ListLoadedSegments(mock.Anything).Return(nil, nil).Once()

			recycled := make([]int64, 0, 1)
			mockRecycle := mockey.Mock((*GarbageCollector).RecycleDroppedSegment).
				To(func(_ *GarbageCollector, _ context.Context, segmentID int64, _ *meta.SegmentInfo) {
					recycled = append(recycled, segmentID)
				}).Build()
			defer mockRecycle.UnPatch()

			gc := NewTestGarbageCollector(mt, handler, GcTestDomainOption(&snapshot.SnapshotTestMetas{IndexMeta: im}, GcOption{DropTolerance: 0}))
			gc.RecycleDroppedSegments(context.Background(), nil)

			require.Equal(t, []int64{parentSegmentID}, recycled)
			handler.AssertNotCalled(t, "GetCollection", mock.Anything, mock.Anything)
		})
	}
}

func setupDroppedSegmentWithIndexForGC(t *testing.T) (*meta.Meta, *snapshot.SnapshotTestMetas, *meta.SegmentInfo, *model.SegmentIndex, string) {
	t.Helper()
	ctx := context.Background()
	const (
		collID  = int64(100)
		partID  = int64(10)
		segID   = int64(1001)
		fieldID = int64(20)
		indexID = int64(30)
		buildID = int64(40)
		logID   = int64(1)
	)
	// Build the binlog path the same way DecompressBinLog will rebuild it at GC
	// time so assertions stay paramtable-agnostic.
	binlogPath, err := binlog.BuildLogPath(storage.InsertBinlog, collID, partID, segID, fieldID, logID)
	require.NoError(t, err)

	m, dm, err := newMemoryMetaWithSnapshot(t)
	require.NoError(t, err)
	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            segID,
			CollectionID:  collID,
			PartitionID:   partID,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Dropped,
			DroppedAt:     uint64(time.Now().Add(-time.Hour).UnixNano()),
			Binlogs:       []*datapb.FieldBinlog{getFieldBinlogPaths(fieldID, binlogPath)},
		},
	}
	require.NoError(t, m.AddSegment(ctx, segment))

	if dm.IndexMeta.Indexes == nil {
		dm.IndexMeta.Indexes = make(map[UniqueID]map[UniqueID]*model.Index)
	}
	dm.IndexMeta.Indexes[collID] = map[UniqueID]*model.Index{
		indexID: {
			CollectionID: collID,
			FieldID:      fieldID,
			IndexID:      indexID,
			IndexName:    "deleted-index",
			IsDeleted:    true,
		},
	}
	segIdx := &model.SegmentIndex{
		SegmentID:             segID,
		CollectionID:          collID,
		PartitionID:           partID,
		IndexID:               indexID,
		BuildID:               buildID,
		IndexVersion:          1,
		IndexStorePathVersion: 0,
		IndexState:            commonpb.IndexState_Finished,
		IndexFileKeys:         []string{"idx-file"},
	}
	require.NoError(t, dm.IndexMeta.AddSegmentIndex(ctx, segIdx))
	return m, dm, segment, segIdx, binlogPath
}

func TestGarbageCollector_recycleDroppedSegments_RecyclesSegmentIndexMeta(t *testing.T) {
	ctx := context.Background()
	m, dm, segment, segIdx, binlogPath := setupDroppedSegmentWithIndexForGC(t)

	expectedIndexFile := path.Join("root", common.SegmentIndexV0Path, strconv.FormatInt(segIdx.BuildID, 10),
		strconv.FormatInt(segIdx.IndexVersion, 10), strconv.FormatInt(segIdx.PartitionID, 10),
		strconv.FormatInt(segIdx.SegmentID, 10), "idx-file")

	cm := mocks.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("root").Maybe()
	var mu sync.Mutex
	removed := make([]string, 0, 2)
	cm.EXPECT().Remove(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, filePath string) error {
			mu.Lock()
			defer mu.Unlock()
			removed = append(removed, filePath)
			return nil
		}).Maybe()

	gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
		Cli:           cm,
		DropTolerance: 0,
	}))

	assert.Empty(t, dm.IndexMeta.GetSegmentIndexes(segment.CollectionID, segment.ID),
		"deleted field indexes are filtered by the existing query API")
	assert.Len(t, dm.IndexMeta.GetAllSegmentIndexes(segment.ID), 1)

	gc.RecycleDroppedSegments(ctx, nil)

	assert.Nil(t, m.GetSegment(ctx, segment.ID))
	assert.Empty(t, dm.IndexMeta.GetAllSegmentIndexes(segment.ID))
	mu.Lock()
	assert.ElementsMatch(t, []string{binlogPath, expectedIndexFile}, removed)
	mu.Unlock()
}

// TestGarbageCollector_recycleDroppedSegments_StorageV3WithoutManifest pins that
// a StorageV3 segment dropped before any manifest was written (import retry,
// failure, or cleanup) is removed from meta instead of erroring forever on the
// empty manifest path.
func TestGarbageCollector_recycleDroppedSegments_StorageV3WithoutManifest(t *testing.T) {
	ctx := context.Background()
	m, dm, err := newMemoryMetaWithSnapshot(t)
	require.NoError(t, err)
	const segID = int64(1001)
	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             segID,
			CollectionID:   100,
			PartitionID:    10,
			InsertChannel:  "ch1",
			State:          commonpb.SegmentState_Dropped,
			DroppedAt:      uint64(time.Now().Add(-time.Hour).UnixNano()),
			StorageVersion: storage.StorageV3,
		},
	}
	require.NoError(t, m.AddSegment(ctx, segment))

	cm := mocks.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("root").Maybe()
	gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
		Cli:           cm,
		DropTolerance: 0,
	}))

	gc.RecycleDroppedSegments(ctx, nil)

	assert.Nil(t, m.GetSegment(ctx, segID))
}

func TestGarbageCollector_recycleDroppedSegments_FileDeleteFailureKeepsMeta(t *testing.T) {
	ctx := context.Background()
	m, dm, segment, _, _ := setupDroppedSegmentWithIndexForGC(t)

	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test"))
	gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
		Cli:           cli,
		DropTolerance: 0,
	}))

	mockRemoveObjectFiles := mockey.Mock((*GarbageCollector).RemoveObjectFiles).Return(errors.New("remove failed")).Build()
	defer mockRemoveObjectFiles.UnPatch()

	gc.RecycleDroppedSegments(ctx, nil)

	assert.NotNil(t, m.GetSegment(ctx, segment.ID))
	assert.Len(t, dm.IndexMeta.GetAllSegmentIndexes(segment.ID), 1)
}

func TestGarbageCollector_recycleDroppedSegments_IndexMetaFailureKeepsSegmentMeta(t *testing.T) {
	ctx := context.Background()
	m, dm, segment, _, _ := setupDroppedSegmentWithIndexForGC(t)

	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test"))
	gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
		Cli:           cli,
		DropTolerance: 0,
	}))

	mockRemoveObjectFiles := mockey.Mock((*GarbageCollector).RemoveObjectFiles).Return(nil).Build()
	defer mockRemoveObjectFiles.UnPatch()
	mockRemoveSegmentIndex := mockey.Mock((*index.IndexMeta).RemoveSegmentIndex).Return(errors.New("meta failed")).Build()
	defer mockRemoveSegmentIndex.UnPatch()

	gc.RecycleDroppedSegments(ctx, nil)

	assert.NotNil(t, m.GetSegment(ctx, segment.ID))
	assert.Len(t, dm.IndexMeta.GetAllSegmentIndexes(segment.ID), 1)
}

func TestGarbageCollector_recycleDroppedSegments_IndexSnapshotReference(t *testing.T) {
	ctx := context.Background()
	m, dm, segment, segIdx, _ := setupDroppedSegmentWithIndexForGC(t)
	dm.SnapshotMeta = &snapshot.SnapshotMeta{}
	m.CompactionProtection = dm.SnapshotMeta

	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test"))
	gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
		Cli:           cli,
		DropTolerance: 0,
	}))

	mockIsSegmentBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsSegmentGCBlocked).Return(false).Build()
	defer mockIsSegmentBlocked.UnPatch()
	mockIsBuildIDBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsBuildIDGCBlocked).To(
		func(sm *snapshot.SnapshotMeta, collID, buildID int64) bool {
			return buildID == segIdx.BuildID
		}).Build()
	defer mockIsBuildIDBlocked.UnPatch()

	removeObjectFilesCalled := false
	mockRemoveObjectFiles := mockey.Mock((*GarbageCollector).RemoveObjectFiles).To(
		func(gc *GarbageCollector, ctx context.Context, logs map[string]struct{}) error {
			removeObjectFilesCalled = true
			return nil
		}).Build()
	defer mockRemoveObjectFiles.UnPatch()

	gc.RecycleDroppedSegments(ctx, nil)

	assert.NotNil(t, m.GetSegment(ctx, segment.ID))
	assert.Len(t, dm.IndexMeta.GetAllSegmentIndexes(segment.ID), 1)
	assert.False(t, removeObjectFilesCalled)
}

func TestGarbageCollector_recycleDroppedSegment_DropSegmentFailure(t *testing.T) {
	ctx := context.Background()
	m, dm, segment, _, _ := setupDroppedSegmentWithIndexForGC(t)
	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test"))
	gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
		Cli:           cli,
		DropTolerance: 0,
	}))

	mockRemoveObjectFiles := mockey.Mock((*GarbageCollector).RemoveObjectFiles).Return(nil).Build()
	defer mockRemoveObjectFiles.UnPatch()
	mockDropSegment := mockey.Mock((*meta.Meta).DropSegment).Return(errors.New("drop segment failed")).Build()
	defer mockDropSegment.UnPatch()

	gc.RecycleDroppedSegment(ctx, segment.ID, segment)

	assert.NotNil(t, m.GetSegment(ctx, segment.ID))
}

func TestGarbageCollector_DroppedSegmentIndexHelpers(t *testing.T) {
	ctx := context.Background()
	m, dm, segment, segIdx, _ := setupDroppedSegmentWithIndexForGC(t)

	gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
		Cli: storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test")),
	}))

	segIndexes, indexFiles, blocked := gc.GetDroppedSegmentIndexFiles(segment.ID)
	require.False(t, blocked)
	require.Len(t, segIndexes, 1)
	assert.Equal(t, segIdx.BuildID, segIndexes[0].BuildID)
	expectedIndexFile := path.Join(gc.Option.Cli.RootPath(), common.SegmentIndexV0Path,
		strconv.FormatInt(segIdx.BuildID, 10), strconv.FormatInt(segIdx.IndexVersion, 10),
		strconv.FormatInt(segIdx.PartitionID, 10), strconv.FormatInt(segIdx.SegmentID, 10), "idx-file")
	assert.Contains(t, indexFiles, expectedIndexFile)

	assert.Nil(t, (&GarbageCollector{}).getAllSegmentIndexesForDroppedSegment(segment.ID))
	assert.NoError(t, gc.removeDroppedSegmentIndexMeta(ctx, nil))
	require.NoError(t, gc.removeDroppedSegmentIndexMeta(ctx, segIndexes))
	assert.Empty(t, dm.IndexMeta.GetAllSegmentIndexes(segment.ID))
}

func TestGarbageCollector_getDroppedSegmentIndexFiles_BlockedReturnsNilFiles(t *testing.T) {
	m, dm, segment, segIdx, _ := setupDroppedSegmentWithIndexForGC(t)
	dm.SnapshotMeta = &snapshot.SnapshotMeta{}
	m.CompactionProtection = dm.SnapshotMeta
	gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
		Cli: storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test")),
	}))

	mockIsBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsBuildIDGCBlocked).To(
		func(sm *snapshot.SnapshotMeta, collID, buildID int64) bool {
			return buildID == segIdx.BuildID
		}).Build()
	defer mockIsBlocked.UnPatch()

	segIndexes, indexFiles, blocked := gc.GetDroppedSegmentIndexFiles(segment.ID)
	assert.True(t, blocked)
	assert.Nil(t, indexFiles)
	assert.Len(t, segIndexes, 1)
}

func TestGarbageCollector_recycleDroppedSegment_CancellationShortCircuit(t *testing.T) {
	t.Run("cancel before files step", func(t *testing.T) {
		m, dm, segment, _, _ := setupDroppedSegmentWithIndexForGC(t)
		gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
			Cli:           storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test-gc-cancel-1")),
			DropTolerance: 0,
		}))

		var removeCalled atomic.Bool
		mockRemove := mockey.Mock((*GarbageCollector).RemoveObjectFiles).To(
			func(gc *GarbageCollector, ctx context.Context, files map[string]struct{}) error {
				removeCalled.Store(true)
				return nil
			}).Build()
		defer mockRemove.UnPatch()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		gc.RecycleDroppedSegment(ctx, segment.ID, segment)

		assert.False(t, removeCalled.Load(), "file removal must be skipped when ctx is canceled before the files step")
		assert.NotNil(t, m.GetSegment(context.Background(), segment.ID))
	})

	t.Run("cancel between files and index meta", func(t *testing.T) {
		m, dm, segment, _, _ := setupDroppedSegmentWithIndexForGC(t)
		gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
			Cli:           storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test-gc-cancel-2")),
			DropTolerance: 0,
		}))

		ctx, cancel := context.WithCancel(context.Background())
		mockRemove := mockey.Mock((*GarbageCollector).RemoveObjectFiles).To(
			func(gc *GarbageCollector, c context.Context, files map[string]struct{}) error {
				cancel()
				return nil
			}).Build()
		defer mockRemove.UnPatch()

		var indexMetaCalled atomic.Bool
		mockIdx := mockey.Mock((*GarbageCollector).removeDroppedSegmentIndexMeta).To(
			func(gc *GarbageCollector, c context.Context, idx []*model.SegmentIndex) error {
				indexMetaCalled.Store(true)
				return nil
			}).Build()
		defer mockIdx.UnPatch()

		gc.RecycleDroppedSegment(ctx, segment.ID, segment)

		assert.False(t, indexMetaCalled.Load(), "index meta step must be skipped when ctx is canceled mid-segment")
		// segment meta should still exist since DropSegment never ran.
		assert.NotNil(t, m.GetSegment(context.Background(), segment.ID))
	})
}

func TestGarbageCollector_getDroppedSegmentIndexFiles_EdgeCases(t *testing.T) {
	t.Run("empty segIndexes returns nil maps", func(t *testing.T) {
		m, dm, err := newMemoryMetaWithSnapshot(t)
		require.NoError(t, err)
		gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
			Cli: storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test")),
		}))
		segIndexes, indexFiles, blocked := gc.GetDroppedSegmentIndexFiles(9999)
		assert.False(t, blocked)
		assert.Nil(t, segIndexes)
		assert.Nil(t, indexFiles)
	})

	t.Run("nil snapshotMeta skips block check", func(t *testing.T) {
		m, dm, segment, segIdx, _ := setupDroppedSegmentWithIndexForGC(t)
		// newMemoryMeta always wires a snapshotMeta; clear it to exercise the
		// nil-guard path in getDroppedSegmentIndexFiles.
		dm.SnapshotMeta = nil
		m.CompactionProtection = nil
		gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
			Cli: storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test")),
		}))
		segIndexes, indexFiles, blocked := gc.GetDroppedSegmentIndexFiles(segment.ID)
		assert.False(t, blocked)
		require.Len(t, segIndexes, 1)
		assert.Equal(t, segIdx.BuildID, segIndexes[0].BuildID)
		assert.NotEmpty(t, indexFiles)
	})

	t.Run("non-blocked snapshotMeta returns full file set", func(t *testing.T) {
		m, dm, segment, _, _ := setupDroppedSegmentWithIndexForGC(t)
		dm.SnapshotMeta = &snapshot.SnapshotMeta{}
		m.CompactionProtection = dm.SnapshotMeta
		gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
			Cli: storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test")),
		}))
		mockIsBlocked := mockey.Mock((*snapshot.SnapshotMeta).IsBuildIDGCBlocked).Return(false).Build()
		defer mockIsBlocked.UnPatch()

		segIndexes, indexFiles, blocked := gc.GetDroppedSegmentIndexFiles(segment.ID)
		assert.False(t, blocked)
		require.Len(t, segIndexes, 1)
		assert.NotEmpty(t, indexFiles)
	})
}

func TestGarbageCollector_removeDroppedSegmentFilesV3(t *testing.T) {
	ctx := context.Background()
	basePath := "root/insert_log/100/10/2001"
	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             2001,
			CollectionID:   100,
			PartitionID:    10,
			State:          commonpb.SegmentState_Dropped,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(basePath, 1),
		},
	}

	t.Run("success with index files", func(t *testing.T) {
		cm := mocks.NewChunkManager(t)
		cm.EXPECT().RootPath().Return("root").Maybe()
		cm.EXPECT().RemoveWithPrefix(mock.Anything, basePath+"/").Return(nil).Once()
		cm.EXPECT().Remove(mock.Anything, "root/index_files/40/1/10/2001/idx-file").Return(nil).Once()
		gc := NewTestGarbageCollector(nil, nil, GcOption{Cli: cm})

		err := gc.RemoveDroppedSegmentFiles(ctx, segment, map[string]struct{}{
			"root/index_files/40/1/10/2001/idx-file": {},
		})
		assert.NoError(t, err)
	})

	t.Run("invalid manifest", func(t *testing.T) {
		cm := mocks.NewChunkManager(t)
		gc := NewTestGarbageCollector(nil, nil, GcOption{Cli: cm})
		invalid := segment.Clone()
		invalid.ManifestPath = "invalid"

		assert.Error(t, gc.RemoveDroppedSegmentFiles(ctx, invalid, nil))
	})

	t.Run("remove base path failed", func(t *testing.T) {
		cm := mocks.NewChunkManager(t)
		cm.EXPECT().RootPath().Return("root").Maybe()
		cm.EXPECT().RemoveWithPrefix(mock.Anything, basePath+"/").Return(errors.New("remove failed")).Once()
		gc := NewTestGarbageCollector(nil, nil, GcOption{Cli: cm})

		assert.Error(t, gc.RemoveDroppedSegmentFiles(ctx, segment, nil))
	})

	t.Run("remote not found semantics unchanged", func(t *testing.T) {
		cm := mocks.NewChunkManager(t)
		cm.EXPECT().RootPath().Return("root").Maybe()
		cm.EXPECT().RemoveWithPrefix(mock.Anything, basePath+"/").Return(os.ErrNotExist).Once()
		gc := NewTestGarbageCollector(nil, nil, GcOption{Cli: cm})

		assert.ErrorIs(t, gc.RemoveDroppedSegmentFiles(ctx, segment, nil), os.ErrNotExist)
	})

	t.Run("remove index file failed", func(t *testing.T) {
		cm := mocks.NewChunkManager(t)
		cm.EXPECT().RootPath().Return("root").Maybe()
		// On 3.0 the dropped-segment index file list comes from index meta,
		// not from the manifest under basePath, so basePath removal does not
		// need to wait on index-file removal succeeding: it always runs first.
		cm.EXPECT().RemoveWithPrefix(mock.Anything, basePath+"/").Return(nil).Once()
		cm.EXPECT().Remove(mock.Anything, "root/index_files/40/1/10/2001/idx-file").Return(errors.New("remove failed")).Once()
		gc := NewTestGarbageCollector(nil, nil, GcOption{Cli: cm})

		err := gc.RemoveDroppedSegmentFiles(ctx, segment, map[string]struct{}{
			"root/index_files/40/1/10/2001/idx-file": {},
		})
		assert.Error(t, err)
	})

	// On 3.0 the index file list comes from index meta rather than the
	// manifest at basePath, so there is no orphan risk in removing basePath
	// first: it is deleted before the index files.
	t.Run("basePath removed before index files", func(t *testing.T) {
		var mu sync.Mutex
		var calls []string
		cm := mocks.NewChunkManager(t)
		cm.EXPECT().RootPath().Return("root").Maybe()
		cm.EXPECT().Remove(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, file string) error {
			mu.Lock()
			defer mu.Unlock()
			calls = append(calls, file)
			return nil
		})
		cm.EXPECT().RemoveWithPrefix(mock.Anything, basePath+"/").RunAndReturn(func(_ context.Context, prefix string) error {
			mu.Lock()
			defer mu.Unlock()
			calls = append(calls, prefix)
			return nil
		}).Once()
		gc := NewTestGarbageCollector(nil, nil, GcOption{Cli: cm})

		require.NoError(t, gc.RemoveDroppedSegmentFiles(ctx, segment, map[string]struct{}{
			"root/index_files/40/1/10/2001/idx-file":  {},
			"root/index_files/40/1/10/2001/idx-file2": {},
		}))
		require.Len(t, calls, 3)
		assert.Equal(t, basePath+"/", calls[0])
	})
}

func Test_parseV3Owner(t *testing.T) {
	rootPath := "files"

	t.Run("valid V3 data path", func(t *testing.T) {
		_, segID, err := parseV3Owner(rootPath, "files/insert_log/1/10/100/_data/0_abc.parquet")
		assert.NoError(t, err)
		assert.Equal(t, int64(100), segID)
	})

	t.Run("valid V3 stats path", func(t *testing.T) {
		_, segID, err := parseV3Owner(rootPath, "files/insert_log/1/10/200/_stats/bloom_filter.101/42")
		assert.NoError(t, err)
		assert.Equal(t, int64(200), segID)
	})

	t.Run("valid V3 delta path", func(t *testing.T) {
		_, segID, err := parseV3Owner(rootPath, "files/insert_log/1/10/300/_delta/501")
		assert.NoError(t, err)
		assert.Equal(t, int64(300), segID)
	})

	t.Run("valid V3 metadata path", func(t *testing.T) {
		_, segID, err := parseV3Owner(rootPath, "files/insert_log/1/10/400/_metadata/manifest-5.avro")
		assert.NoError(t, err)
		assert.Equal(t, int64(400), segID)
	})

	t.Run("not insert_log prefix", func(t *testing.T) {
		_, _, err := parseV3Owner(rootPath, "files/delta_log/1/10/100/501")
		assert.Error(t, err)
	})

	t.Run("too few parts", func(t *testing.T) {
		_, _, err := parseV3Owner(rootPath, "files/insert_log/1/10")
		assert.Error(t, err)
	})

	t.Run("wrong rootPath", func(t *testing.T) {
		_, _, err := parseV3Owner("other_root", "files/insert_log/1/10/100/_data/file")
		assert.Error(t, err)
	})

	t.Run("non-numeric segmentID", func(t *testing.T) {
		_, _, err := parseV3Owner(rootPath, "files/insert_log/1/10/not-a-number/_data/file")
		assert.Error(t, err)
	})
}

func TestGarbageCollectorRemoveDroppedSegmentFilesRejectsUnsafeLocalManifestRoot(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cli := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	gc := &GarbageCollector{Option: GcOption{Cli: cli}}
	sentinelPath := path.Join(root, "sentinel")
	require.NoError(t, cli.Write(ctx, sentinelPath, []byte("keep")))

	unsafeBasePaths := []string{
		"",
		".",
		"/",
		"../outside",
		root,
		"s3://bucket/files/insert_log/100/10/2001",
		"insert_log",
		"insert_log/100/10/20010",
	}
	for _, basePath := range unsafeBasePaths {
		t.Run(fmt.Sprintf("base_%q", basePath), func(t *testing.T) {
			segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID:             2001,
				StorageVersion: storage.StorageV3,
				ManifestPath:   packed.MarshalManifestPath(basePath, 1),
			}}
			err := gc.RemoveDroppedSegmentFiles(ctx, segment, nil)
			require.Error(t, err)
			content, readErr := cli.Read(ctx, sentinelPath)
			require.NoError(t, readErr)
			assert.Equal(t, []byte("keep"), content)
		})
	}
}

func TestGarbageCollectorRemoveDroppedSegmentFilesUsesSegmentBoundary(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cli := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	gc := &GarbageCollector{Option: GcOption{Cli: cli}}
	segmentFile := path.Join(root, "files/insert_log/100/10/2001/data")
	siblingFile := path.Join(root, "files/insert_log/100/10/20010/data")
	require.NoError(t, cli.Write(ctx, segmentFile, []byte("remove")))
	require.NoError(t, cli.Write(ctx, siblingFile, []byte("keep")))

	segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:             2001,
		CollectionID:   100,
		PartitionID:    10,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath(path.Join(root, "files/insert_log/100/10/2001"), 1),
	}}
	require.NoError(t, gc.RemoveDroppedSegmentFiles(ctx, segment, nil))

	segmentExists, err := cli.Exist(ctx, segmentFile)
	require.NoError(t, err)
	assert.False(t, segmentExists)
	siblingContent, err := cli.Read(ctx, siblingFile)
	require.NoError(t, err)
	assert.Equal(t, []byte("keep"), siblingContent)
}

func TestGarbageCollectorRemoveDroppedSegmentFilesRejectsForeignLocalRoot(t *testing.T) {
	ctx := context.Background()
	testRoot := t.TempDir()
	root := path.Join(testRoot, "owned")
	cli := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	gc := &GarbageCollector{Option: GcOption{Cli: cli}}
	for _, otherRoot := range []string{path.Join(testRoot, "other"), root + "-other"} {
		t.Run(path.Base(otherRoot), func(t *testing.T) {
			basePath := path.Join(otherRoot, "insert_log/100/10/2001")
			sentinelPath := path.Join(basePath, "data")
			require.NoError(t, cli.Write(ctx, sentinelPath, []byte("keep foreign data")))
			segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: 2001, CollectionID: 100, PartitionID: 10,
				StorageVersion: storage.StorageV3,
				ManifestPath:   packed.MarshalManifestPath(basePath, 1),
			}}
			require.ErrorIs(t, gc.RemoveDroppedSegmentFiles(ctx, segment, nil), merr.ErrDataIntegrity)
			content, err := cli.Read(ctx, sentinelPath)
			require.NoError(t, err)
			assert.Equal(t, "keep foreign data", string(content))
		})
	}
}

func TestGarbageCollectorRemoveDroppedSegmentFilesLocalFilesystemRoot(t *testing.T) {
	ctx := context.Background()
	// Even with a filesystem-wide configured root, only test-owned files are
	// created and deleted; the manifest's segment suffix remains mandatory.
	testRoot, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	basePath := path.Join(testRoot, "insert_log/100/10/2001")
	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/"))
	gc := &GarbageCollector{Option: GcOption{Cli: cli}}
	filePath := path.Join(basePath, "data")
	require.NoError(t, cli.Write(ctx, filePath, []byte("remove")))
	segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 2001, CollectionID: 100, PartitionID: 10,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath(basePath, 1),
	}}
	require.NoError(t, gc.RemoveDroppedSegmentFiles(ctx, segment, nil))
	assert.NoFileExists(t, filePath)
}

func TestGarbageCollectorRemoveDroppedSegmentFilesAllowsMissingLocalSuffix(t *testing.T) {
	for _, existingSuffix := range []string{"", "insert_log/100/10"} {
		t.Run(fmt.Sprintf("existing_%q", existingSuffix), func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			cli := storage.NewLocalChunkManager(objectstorage.RootPath(root))
			gc := NewTestGarbageCollector(nil, nil, GcOption{Cli: cli})
			require.NoError(t, os.MkdirAll(path.Join(root, existingSuffix), 0o755))
			basePath := path.Join(root, "insert_log/100/10/2001")
			segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: 2001, CollectionID: 100, PartitionID: 10,
				StorageVersion: storage.StorageV3,
				ManifestPath:   packed.MarshalManifestPath(basePath, 1),
			}}
			indexFile := path.Join(root, "index_files/40/1/10/2001/idx-file")
			require.NoError(t, cli.Write(ctx, indexFile, []byte("remove index")))
			segment.ID = 20010
			require.ErrorIs(t, gc.RemoveDroppedSegmentFiles(ctx, segment, map[string]struct{}{indexFile: {}}), merr.ErrDataIntegrity)
			require.FileExists(t, indexFile, "a missing base must not bypass segment identity validation")
			segment.ID = 2001
			for range 2 {
				// Exercise the real local prefix walker: a missing base returns
				// ENOENT unless GC recognizes that data removal is already done.
				require.NoError(t, gc.RemoveDroppedSegmentFiles(ctx, segment, map[string]struct{}{indexFile: {}}))
				assert.NoFileExists(t, indexFile)
				assert.NoDirExists(t, basePath)
			}
		})
	}
}

func TestGarbageCollector_recycleDroppedSegment_MissingLocalV3DataStillRemovesMeta(t *testing.T) {
	ctx := context.Background()
	m, dm, segment, _, _ := setupDroppedSegmentWithIndexForGC(t)
	root := t.TempDir()
	cli := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	basePath := path.Join(root, "files/insert_log/100/10/1001")
	segment.StorageVersion = storage.StorageV3
	segment.ManifestPath = packed.MarshalManifestPath(basePath, 1)
	gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcOption{Cli: cli})
	_, indexFiles, indexSnapshotBlocked := gc.GetDroppedSegmentIndexFiles(segment.ID)
	require.False(t, indexSnapshotBlocked)
	require.NotEmpty(t, indexFiles)
	for file := range indexFiles {
		require.NoError(t, cli.Write(ctx, file, []byte("remaining index")))
	}
	sibling := path.Join(root, "files/insert_log/100/10/10010/data")
	require.NoError(t, cli.Write(ctx, sibling, []byte("keep sibling")))
	require.NoDirExists(t, basePath)

	gc.RecycleDroppedSegment(ctx, segment.ID, segment)

	assert.Nil(t, m.GetSegment(ctx, segment.ID))
	assert.Empty(t, dm.IndexMeta.GetAllSegmentIndexes(segment.ID))
	for file := range indexFiles {
		assert.NoFileExists(t, file)
	}
	contents, err := cli.Read(ctx, sibling)
	require.NoError(t, err)
	assert.Equal(t, "keep sibling", string(contents))
}

func TestGarbageCollectorRemoveDroppedSegmentFilesRejectsInvalidConfiguredRoot(t *testing.T) {
	segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 2001, CollectionID: 100, PartitionID: 10,
		StorageVersion: storage.StorageV3,
	}}
	t.Run("relative local root", func(t *testing.T) {
		cli := storage.NewLocalChunkManager(objectstorage.RootPath("data"))
		gc := &GarbageCollector{Option: GcOption{Cli: cli}}
		segment.ManifestPath = packed.MarshalManifestPath(path.Join(t.TempDir(), "insert_log/100/10/2001"), 1)
		require.ErrorIs(t, gc.RemoveDroppedSegmentFiles(context.Background(), segment, nil), merr.ErrDataIntegrity)
	})
	for _, root := range []string{"/", "/files", "s3://bucket/files"} {
		t.Run(fmt.Sprintf("remote_root_%q", root), func(t *testing.T) {
			cli := &gcRootedChunkManager{root: root}
			gc := &GarbageCollector{Option: GcOption{Cli: cli}}
			segment.ManifestPath = packed.MarshalManifestPath("files/insert_log/100/10/2001", 1)
			require.ErrorIs(t, gc.RemoveDroppedSegmentFiles(context.Background(), segment, nil), merr.ErrDataIntegrity)
			assert.False(t, cli.removeCalled)
		})
	}
}

type gcRootedChunkManager struct {
	storage.ChunkManager
	root          string
	removeCalled  bool
	removedPrefix string
}

func (cm *gcRootedChunkManager) RootPath() string {
	return cm.root
}

func (cm *gcRootedChunkManager) RemoveWithPrefix(_ context.Context, prefix string) error {
	cm.removeCalled = true
	cm.removedPrefix = prefix
	return nil
}

// A manifest must identify both the configured namespace and this segment;
// matching IDs alone do not authorize deletion in another instance's prefix.
func TestGarbageCollectorRemoveDroppedSegmentFilesRejectsMalformedRemoteManifestBase(t *testing.T) {
	unsafeBasePaths := []string{
		"files/insert_log",
		"files/insert_log/100/10/20010",
		"/files/insert_log/100/10/2001",
		"s3://bucket/files/insert_log/100/10/2001",
		"../insert_log/100/10/2001",
		"other/insert_log/100/10/2001",
		"files-other/insert_log/100/10/2001",
		"insert_log/100/10/2001",
	}
	for _, basePath := range unsafeBasePaths {
		t.Run(fmt.Sprintf("base_%q", basePath), func(t *testing.T) {
			cli := &gcRootedChunkManager{root: "files"}
			gc := &GarbageCollector{Option: GcOption{Cli: cli}}
			segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID:             2001,
				CollectionID:   100,
				PartitionID:    10,
				StorageVersion: storage.StorageV3,
				ManifestPath:   packed.MarshalManifestPath(basePath, 1),
			}}
			err := gc.RemoveDroppedSegmentFiles(context.Background(), segment, nil)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			assert.False(t, cli.removeCalled)
		})
	}
}

func TestGarbageCollectorRemoveDroppedSegmentFilesUsesCompleteRemoteKey(t *testing.T) {
	for _, tc := range []struct {
		name string
		root string
		base string
	}{
		{"configured prefix", "files", "files/insert_log/100/10/2001"},
		{"nested prefix", "tenant/files", "tenant/files/insert_log/100/10/2001"},
		{"layout prefix within root", "files", "files/legacy/insert_log/100/10/2001"},
		{"bucket root complete key", "", "files/insert_log/100/10/2001"},
		{"dot bucket root complete key", ".", "files/insert_log/100/10/2001"},
		{"parent component is part of object key", "files", "files/tmp/../insert_log/100/10/2001"},
		{"dot component is part of object key", "files", "files/./insert_log/100/10/2001"},
		{"repeated separator is part of object key", "files", "files//insert_log/100/10/2001"},
		{"trailing directory separator", "files", "files/insert_log/100/10/2001/"},
		{"parent component at bucket root", "", "../insert_log/100/10/2001"},
		{"parent component within bucket", ".", "tmp/../insert_log/100/10/2001"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := &gcRootedChunkManager{root: tc.root}
			gc := &GarbageCollector{Option: GcOption{Cli: cli}}
			segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID:             2001,
				CollectionID:   100,
				PartitionID:    10,
				StorageVersion: storage.StorageV3,
				ManifestPath:   packed.MarshalManifestPath(tc.base, 1),
			}}

			require.NoError(t, gc.RemoveDroppedSegmentFiles(context.Background(), segment, nil))
			assert.True(t, cli.removeCalled)
			assert.Equal(t, strings.TrimRight(tc.base, "/")+"/", cli.removedPrefix)
		})
	}
}

func TestGarbageCollectorRemoveDroppedSegmentFilesRemoteBucketRoot(t *testing.T) {
	for _, root := range []string{"", "."} {
		t.Run(fmt.Sprintf("root_%q", root), func(t *testing.T) {
			cli := &gcRootedChunkManager{root: root}
			gc := &GarbageCollector{Option: GcOption{Cli: cli}}
			segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID:             2001,
				CollectionID:   100,
				PartitionID:    10,
				StorageVersion: storage.StorageV3,
				ManifestPath:   packed.MarshalManifestPath(path.Join(root, "insert_log/100/10/2001"), 1),
			}}
			require.NoError(t, gc.RemoveDroppedSegmentFiles(context.Background(), segment, nil))
			assert.Equal(t, "insert_log/100/10/2001/", cli.removedPrefix)

			for _, unsafeBase := range []string{"", ".", "..", "insert_log/100/10/20010"} {
				cli.removeCalled = false
				segment.ManifestPath = packed.MarshalManifestPath(unsafeBase, 1)
				require.Error(t, gc.RemoveDroppedSegmentFiles(context.Background(), segment, nil))
				assert.False(t, cli.removeCalled)
			}
		})
	}
}

func TestGarbageCollector_recycleSnapshots_OrphanCleanup(t *testing.T) {
	ctx := context.Background()

	setupGCTest := func(t *testing.T, sm *snapshot.SnapshotMeta, broker *broker2.MockBroker) *GarbageCollector {
		smM := sm
		m := &meta.Meta{
			Segments:             &meta.SegmentsInfo{Segments: make(map[int64]*meta.SegmentInfo)},
			ChannelCPs:           meta.NewChannelCps(),
			CompactionProtection: smM,
		}
		if sm != nil {
			m.CompactionProtection = sm
		}
		gc := NewTestGarbageCollector(m, meta.NewMockHandlerWithMeta(m), GcTestDomainOption(&snapshot.SnapshotTestMetas{SnapshotMeta: sm}, GcOption{Broker: broker}))
		return gc
	}

	t.Run("orphan_collection_deleted", func(t *testing.T) {
		// Snapshot belongs to a dropped collection → should be cleaned up
		sm := snapshot.CreateTestSnapshotMeta(t)
		snapshot.InsertTestSnapshot(sm, &datapb.SnapshotInfo{
			Id:           1,
			Name:         "orphan_snap",
			CollectionId: 100,
			State:        datapb.SnapshotState_SnapshotStateCommitted,
		}, nil, nil)

		broker := broker2.NewMockBroker(t)
		broker.EXPECT().HasCollection(mock.Anything, int64(100)).Return(false, nil).Once()
		gc := setupGCTest(t, sm, broker)

		// Mock catalog calls to skip pending/deleting cleanup, reach orphan cleanup
		mockGetPending := mockey.Mock((*snapshot.SnapshotMeta).GetPendingSnapshots).Return(nil, nil).Build()
		defer mockGetPending.UnPatch()
		mockGetDeleting := mockey.Mock((*snapshot.SnapshotMeta).GetDeletingSnapshots).Return(nil, nil).Build()
		defer mockGetDeleting.UnPatch()

		// Mock DropSnapshot internals for DropSnapshotsByCollection
		mockSave := mockey.Mock((*datacoord.Catalog).SaveSnapshot).Return(nil).Build()
		defer mockSave.UnPatch()
		mockDropCatalog := mockey.Mock((*datacoord.Catalog).DropSnapshot).Return(nil).Build()
		defer mockDropCatalog.UnPatch()
		mockWriter := mockey.Mock((*snapshotstorage.SnapshotWriter).Drop).Return(nil).Build()
		defer mockWriter.UnPatch()

		gc.recycleSnapshots(ctx, nil)

		// Verify orphan snapshot was cleaned up
		_, exists := sm.SnapshotID2Info.Get(int64(1))
		assert.False(t, exists, "orphan snapshot should be deleted")
	})

	t.Run("collection_still_exists", func(t *testing.T) {
		// Snapshot belongs to an active collection → should NOT be cleaned up
		sm := snapshot.CreateTestSnapshotMeta(t)
		snapshot.InsertTestSnapshot(sm, &datapb.SnapshotInfo{
			Id:           2,
			Name:         "active_snap",
			CollectionId: 200,
			State:        datapb.SnapshotState_SnapshotStateCommitted,
		}, nil, nil)

		broker := broker2.NewMockBroker(t)
		broker.EXPECT().HasCollection(mock.Anything, int64(200)).Return(true, nil).Once()
		gc := setupGCTest(t, sm, broker)

		mockGetPending := mockey.Mock((*snapshot.SnapshotMeta).GetPendingSnapshots).Return(nil, nil).Build()
		defer mockGetPending.UnPatch()
		mockGetDeleting := mockey.Mock((*snapshot.SnapshotMeta).GetDeletingSnapshots).Return(nil, nil).Build()
		defer mockGetDeleting.UnPatch()

		gc.recycleSnapshots(ctx, nil)

		// Verify snapshot was NOT deleted
		_, exists := sm.SnapshotID2Info.Get(int64(2))
		assert.True(t, exists, "snapshot of active collection should not be deleted")
	})

	t.Run("live_collection_reaps_expired_pins_and_keeps_snapshot", func(t *testing.T) {
		// Regression: the GC hoist moved cleanExpiredPinsForCollection in front
		// of the HasCollection check so active collections also get their
		// expired pins reaped — previously they accumulated forever on live
		// collections. Assert that both effects happen: expired pin removed,
		// snapshot still present.
		sm := snapshot.CreateTestSnapshotMeta(t)
		now := time.Now().UnixMilli()
		snapshot.InsertTestSnapshot(sm, &datapb.SnapshotInfo{
			Id:            4,
			Name:          "live_with_expired",
			CollectionId:  400,
			State:         datapb.SnapshotState_SnapshotStateCommitted,
			PinIds:        []int64{9001, 9002},
			PinExpireAtMs: map[int64]int64{9001: now - 1000, 9002: now + 3600000},
		}, nil, nil)

		broker := broker2.NewMockBroker(t)
		broker.EXPECT().HasCollection(mock.Anything, int64(400)).Return(true, nil).Once()
		gc := setupGCTest(t, sm, broker)

		mockGetPending := mockey.Mock((*snapshot.SnapshotMeta).GetPendingSnapshots).Return(nil, nil).Build()
		defer mockGetPending.UnPatch()
		mockGetDeleting := mockey.Mock((*snapshot.SnapshotMeta).GetDeletingSnapshots).Return(nil, nil).Build()
		defer mockGetDeleting.UnPatch()
		// cleanExpiredPinsForCollection persists the reap via SaveSnapshot.
		mockSave := mockey.Mock((*datacoord.Catalog).SaveSnapshot).Return(nil).Build()
		defer mockSave.UnPatch()

		gc.recycleSnapshots(ctx, nil)

		// Snapshot must still exist (live collection, not orphaned).
		updated, exists := sm.SnapshotID2Info.Get(int64(4))
		assert.True(t, exists, "snapshot of live collection must not be deleted")
		// Expired pin 9001 reaped; active pin 9002 preserved.
		assert.ElementsMatch(t, []int64{9002}, updated.GetPinIds(),
			"expired pin must be removed, active pin preserved")
		_, hasExpired := updated.GetPinExpireAtMs()[9001]
		assert.False(t, hasExpired, "expired pin's expiry entry must be removed")
	})

	t.Run("has_collection_error_skips", func(t *testing.T) {
		// HasCollection returns error → should skip, not delete
		sm := snapshot.CreateTestSnapshotMeta(t)
		snapshot.InsertTestSnapshot(sm, &datapb.SnapshotInfo{
			Id:           3,
			Name:         "err_snap",
			CollectionId: 300,
			State:        datapb.SnapshotState_SnapshotStateCommitted,
		}, nil, nil)

		broker := broker2.NewMockBroker(t)
		broker.EXPECT().HasCollection(mock.Anything, int64(300)).Return(false, fmt.Errorf("rpc unavailable")).Once()
		gc := setupGCTest(t, sm, broker)

		mockGetPending := mockey.Mock((*snapshot.SnapshotMeta).GetPendingSnapshots).Return(nil, nil).Build()
		defer mockGetPending.UnPatch()
		mockGetDeleting := mockey.Mock((*snapshot.SnapshotMeta).GetDeletingSnapshots).Return(nil, nil).Build()
		defer mockGetDeleting.UnPatch()

		gc.recycleSnapshots(ctx, nil)

		// Verify snapshot was NOT deleted (error → skip)
		_, exists := sm.SnapshotID2Info.Get(int64(3))
		assert.True(t, exists, "snapshot should not be deleted when HasCollection fails")
	})
}

func TestCheckDroppedSegmentGC_CommitTimestamp(t *testing.T) {
	t.Run("import segment not GCed when commit_timestamp > cpTimestamp", func(t *testing.T) {
		catalog := catalogmocks.NewDataCoordCatalog(t)
		channelExists := mockey.Mock((*catalogmocks.DataCoordCatalog).ChannelExists).Return(true, nil).Build()
		defer channelExists.UnPatch()

		m := &meta.Meta{
			Catalog:    catalog,
			ChannelCPs: meta.NewChannelCps(),
		}

		gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcOption{})

		segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:              200,
			InsertChannel:   "ch-import",
			State:           commonpb.SegmentState_Dropped,
			DroppedAt:       0,
			DmlPosition:     &msgpb.MsgPosition{ChannelName: "ch-import", Timestamp: 1000},
			CommitTimestamp: 5000,
		}}

		// cpTimestamp=3000: effective dml ts is 5000 > 3000 → should NOT GC
		result := gc.checkDroppedSegmentGC(segment, nil, typeutil.NewUniqueSet(), 3000)
		assert.False(t, result, "import segment with commit_ts=5000 should NOT be GCed when cpTimestamp=3000")
	})

	t.Run("import segment GCed when commit_timestamp <= cpTimestamp", func(t *testing.T) {
		catalog := catalogmocks.NewDataCoordCatalog(t)
		channelExists := mockey.Mock((*catalogmocks.DataCoordCatalog).ChannelExists).Return(true, nil).Build()
		defer channelExists.UnPatch()

		m := &meta.Meta{
			Catalog:    catalog,
			ChannelCPs: meta.NewChannelCps(),
		}

		gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcOption{
			DropTolerance: 0,
		})

		segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:              201,
			InsertChannel:   "ch-import",
			State:           commonpb.SegmentState_Dropped,
			DroppedAt:       0,
			DmlPosition:     &msgpb.MsgPosition{ChannelName: "ch-import", Timestamp: 1000},
			CommitTimestamp: 5000,
		}}

		// cpTimestamp=6000: effective dml ts is 5000 <= 6000 → should GC (drop tolerance met since DroppedAt=0)
		result := gc.checkDroppedSegmentGC(segment, nil, typeutil.NewUniqueSet(), 6000)
		assert.True(t, result, "import segment with commit_ts=5000 should be GCed when cpTimestamp=6000")
	})
}

// TestGarbageCollector_recycleDroppedSegment_CtxCanceledBeforeDrop covers
// the third ctx.Err() guard (lines 987-988) by canceling ctx inside
// removeDroppedSegmentIndexMeta so DropSegment must NOT run.
func TestGarbageCollector_recycleDroppedSegment_CtxCanceledBeforeDrop(t *testing.T) {
	m, dm, segment, _, _ := setupDroppedSegmentWithIndexForGC(t)
	cli := storage.NewLocalChunkManager(objectstorage.RootPath("/tmp/test-gc-cancel-drop"))
	gc := NewTestGarbageCollector(m, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
		Cli:           cli,
		DropTolerance: 0,
	}))

	mockRemove := mockey.Mock((*GarbageCollector).RemoveObjectFiles).Return(nil).Build()
	defer mockRemove.UnPatch()

	ctx, cancel := context.WithCancel(context.Background())
	var indexMetaCalls atomic.Int32
	mockIdx := mockey.Mock((*GarbageCollector).removeDroppedSegmentIndexMeta).To(
		func(gc *GarbageCollector, c context.Context, idx []*model.SegmentIndex) error {
			indexMetaCalls.Inc()
			cancel()
			return nil
		}).Build()
	defer mockIdx.UnPatch()

	var dropCalls atomic.Int32
	mockDrop := mockey.Mock((*meta.Meta).DropSegment).To(
		func(m *meta.Meta, ctx context.Context, sid int64) error {
			dropCalls.Inc()
			return nil
		}).Build()
	defer mockDrop.UnPatch()

	gc.RecycleDroppedSegment(ctx, segment.ID, segment)

	assert.Equal(t, int32(1), indexMetaCalls.Load())
	assert.Equal(t, int32(0), dropCalls.Load(),
		"DropSegment must NOT run when ctx is canceled between index-meta and segment-meta steps")
	assert.NotNil(t, m.GetSegment(context.Background(), segment.ID))
}

// TestGarbageCollector_removeDroppedSegmentFiles_LegacyJSONLogs covers the V1/V2
// legacy JSON key index path reconstruction in getJSONKeyLogs.
func TestGarbageCollector_removeDroppedSegmentFiles_LegacyJSONLogs(t *testing.T) {
	ctx := context.Background()
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("root").Maybe()
	var mu sync.Mutex
	removed := make(map[string]struct{})
	cm.EXPECT().Remove(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, filePath string) error {
			mu.Lock()
			defer mu.Unlock()
			removed[filePath] = struct{}{}
			return nil
		}).Maybe()

	gc := NewTestGarbageCollector(nil, nil, GcOption{Cli: cm})
	const textFile = "text/log/file-1"
	const jsonFile = "json-file"
	const indexFile = "idx/extra/file-99"
	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:           7001,
			CollectionID: 100,
			PartitionID:  10,
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				101: {Files: []string{textFile}},
			},
			JsonKeyStats: map[int64]*datapb.JsonKeyStats{
				102: {
					FieldID:                102,
					BuildID:                11,
					Version:                1,
					Files:                  []string{jsonFile},
					JsonKeyStatsDataFormat: 1,
				},
			},
		},
	}

	indexFiles := map[string]struct{}{indexFile: {}}
	require.NoError(t, gc.RemoveDroppedSegmentFiles(ctx, segment, indexFiles))

	expectedJSON := path.Join("root", common.JSONIndexPath, "11", "1", "100", "10", "7001", "102", jsonFile)
	mu.Lock()
	defer mu.Unlock()
	assert.Contains(t, removed, textFile)
	assert.Contains(t, removed, expectedJSON)
	assert.Contains(t, removed, indexFile)
}

// TestGarbageCollector_removeDroppedSegmentFiles_JSONStatsV2 covers the V1/V2
// new-format JSON stats path reconstruction under json_stats/{dataFormat}/....
func TestGarbageCollector_removeDroppedSegmentFiles_JSONStatsV2(t *testing.T) {
	ctx := context.Background()
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("root").Maybe()
	var mu sync.Mutex
	removed := make(map[string]struct{})
	cm.EXPECT().Remove(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, filePath string) error {
			mu.Lock()
			defer mu.Unlock()
			removed[filePath] = struct{}{}
			return nil
		}).Maybe()

	gc := NewTestGarbageCollector(nil, nil, GcOption{Cli: cm})
	const jsonFile = "shared_key_index/inverted_index_0"
	const indexFile = "idx/extra/file-99"
	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:           7001,
			CollectionID: 100,
			PartitionID:  10,
			JsonKeyStats: map[int64]*datapb.JsonKeyStats{
				102: {
					FieldID:                102,
					BuildID:                11,
					Version:                1,
					Files:                  []string{jsonFile},
					JsonKeyStatsDataFormat: 3,
				},
			},
		},
	}

	indexFiles := map[string]struct{}{indexFile: {}}
	require.NoError(t, gc.RemoveDroppedSegmentFiles(ctx, segment, indexFiles))

	expectedJSON := path.Join("root", common.JSONStatsPath, "3", "11", "1", "100", "10", "7001", "102", jsonFile)
	mu.Lock()
	defer mu.Unlock()
	assert.Contains(t, removed, expectedJSON)
	assert.Contains(t, removed, indexFile)
}

func TestParseIndexV1FilePath(t *testing.T) {
	collID, segID, buildID, err := parseIndexV1FilePath("root", "root/index_v1/100/200/300/2000/2/file1")
	require.NoError(t, err)
	assert.Equal(t, int64(100), collID)
	assert.Equal(t, int64(300), segID)
	assert.Equal(t, int64(2000), buildID)

	// Nested keys below the version directory are still attributed to the build.
	collID, segID, buildID, err = parseIndexV1FilePath("root", "root/index_v1/100/200/300/2000/2/dir/file1")
	require.NoError(t, err)
	assert.Equal(t, int64(100), collID)
	assert.Equal(t, int64(300), segID)
	assert.Equal(t, int64(2000), buildID)

	for name, file := range map[string]string{
		"not under the v1 prefix": "root/index_files/2000/2/200/300/file1",
		"too few components":      "root/index_v1/100/200/300/2000/file1",
		"non-numeric collection":  "root/index_v1/abc/200/300/2000/2/file1",
		"non-numeric segment":     "root/index_v1/100/200/abc/2000/2/file1",
		"non-numeric build":       "root/index_v1/100/200/300/abc/2/file1",
	} {
		t.Run(name, func(t *testing.T) {
			_, _, _, err := parseIndexV1FilePath("root", file)
			assert.Error(t, err)
		})
	}
}

func TestGarbageCollector_recycleUnusedImportV3Prefixes(t *testing.T) {
	ctx := context.Background()
	cli := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	gc := NewTestGarbageCollector(nil, meta.NewMockHandler(), GcOption{
		Cli:              cli,
		MissingTolerance: 0, // freshly written objects are already past tolerance
		ImportJobAlive: func(_ context.Context, jobID int64) bool {
			return jobID == 43 // job 43 is still alive; job 42 is an orphan
		},
	})

	orphanPath := path.Join(cli.RootPath(), metautil.BuildImportV3JobPath(42), "plans", "reshard", "10", "plan.pb")
	livePath := path.Join(cli.RootPath(), metautil.BuildImportV3JobPath(43), "plans", "reshard", "10", "plan.pb")
	require.NoError(t, cli.Write(ctx, orphanPath, []byte("orphan")))
	require.NoError(t, cli.Write(ctx, livePath, []byte("live")))

	// The orphan prefix is removed while the live job's prefix is kept.
	gc.recycleUnusedImportV3Prefixes(ctx)
	exist, err := cli.Exist(ctx, orphanPath)
	require.NoError(t, err)
	require.False(t, exist)
	exist, err = cli.Exist(ctx, livePath)
	require.NoError(t, err)
	require.True(t, exist)

	// A nil importJobAlive disables the scan entirely.
	gc.Option.ImportJobAlive = nil
	gc.recycleUnusedImportV3Prefixes(ctx)
	exist, err = cli.Exist(ctx, livePath)
	require.NoError(t, err)
	require.True(t, exist)
}

func TestGarbageCollector_DeletingSnapshotRetriesObjectFailures(t *testing.T) {
	ctx := t.Context()
	for _, failManifest := range []bool{true, false} {
		catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm, err := snapshot.NewSnapshotMeta(ctx, catalog, cm)
		require.NoError(t, err)
		t.Cleanup(sm.Close)
		gc := NewGarbageCollector(nil, nil, GcOption{Cli: cm, SnapshotMeta: sm})
		t.Cleanup(gc.Close)
		info := &datapb.SnapshotInfo{Id: 5000, CollectionId: 100, State: datapb.SnapshotState_SnapshotStateDeleting}
		require.NoError(t, catalog.SaveSnapshot(ctx, info))
		manifestDir, metadataPath := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 5000)
		manifestPath := snapshotstorage.GetSegmentManifestPath(manifestDir, 1000)
		manifestPath2 := snapshotstorage.GetSegmentManifestPath(manifestDir, 1001)
		neighborManifestDir, neighborMetadataPath := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 50001)
		neighborManifestPath := snapshotstorage.GetSegmentManifestPath(neighborManifestDir, 1000)
		for _, file := range []string{manifestPath, manifestPath2, metadataPath, neighborManifestPath, neighborMetadataPath} {
			require.NoError(t, cm.Write(ctx, file, []byte("data")))
		}
		failedFile := metadataPath
		if failManifest {
			failedFile = manifestPath
		}
		var remove func(*storage.LocalChunkManager, context.Context, string) error
		patch := mockey.Mock((*storage.LocalChunkManager).Remove).Origin(&remove).To(
			func(cm *storage.LocalChunkManager, ctx context.Context, file string) error {
				if file == failedFile {
					return assert.AnError
				}
				return remove(cm, ctx, file)
			}).Build()
		defer patch.UnPatch()
		gc.recycleSnapshots(ctx, nil)
		patch.UnPatch()
		rows, err := sm.GetDeletingSnapshots(ctx)
		assert.NoError(t, err)
		assert.Len(t, rows, 1, "a failed object deletion must retain the durable retry marker")
		assert.FileExists(t, failedFile)
		if failManifest {
			assert.NoFileExists(t, manifestPath2, "partial manifest removal leaves remaining manifest and marker for retry")
			assert.FileExists(t, metadataPath)
		}
		gc.recycleSnapshots(ctx, nil)
		rows, err = catalog.ListSnapshots(ctx)
		assert.NoError(t, err)
		assert.Empty(t, rows, "remove the marker only after all objects have been deleted")
		assert.NoFileExists(t, manifestPath)
		assert.NoFileExists(t, manifestPath2)
		assert.NoFileExists(t, metadataPath)
		assert.FileExists(t, neighborManifestPath, "neighboring snapshot directory with shared prefix must survive")
		assert.FileExists(t, neighborMetadataPath)
		gc.Close()
		sm.Close()
	}
}

func TestGarbageCollector_DeletingSnapshotRetriesLostDeleteResponse(t *testing.T) {
	ctx := t.Context()
	catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := snapshot.NewSnapshotMeta(ctx, catalog, cm)
	require.NoError(t, err)
	defer sm.Close()
	gc := NewGarbageCollector(nil, nil, GcOption{Cli: cm, SnapshotMeta: sm})
	defer gc.Close()
	info := &datapb.SnapshotInfo{Id: 5000, CollectionId: 100, State: datapb.SnapshotState_SnapshotStateDeleting}
	require.NoError(t, catalog.SaveSnapshot(ctx, info))
	manifestDir, metadataPath := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 5000)
	manifestPath := snapshotstorage.GetSegmentManifestPath(manifestDir, 1000)
	for _, file := range []string{manifestPath, metadataPath} {
		require.NoError(t, cm.Write(ctx, file, []byte("data")))
	}
	responseLost := false
	var remove func(*storage.LocalChunkManager, context.Context, string) error
	patch := mockey.Mock((*storage.LocalChunkManager).Remove).Origin(&remove).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, file string) error {
			if file != metadataPath {
				return remove(cm, ctx, file)
			}
			if responseLost {
				return merr.WrapErrIoKeyNotFound(file)
			}
			if err := remove(cm, ctx, file); err != nil {
				return err
			}
			responseLost = true
			return assert.AnError
		}).Build()
	defer patch.UnPatch()
	gc.recycleSnapshots(ctx, nil)
	rows, err := sm.GetDeletingSnapshots(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 1, "retain the marker when the successful delete response is lost")
	assert.NoFileExists(t, manifestPath)
	assert.NoFileExists(t, metadataPath)
	gc.recycleSnapshots(ctx, nil)
	rows, err = catalog.ListSnapshots(ctx)
	require.NoError(t, err)
	assert.Empty(t, rows, "a missing metadata object must not prevent retry completion")
}

func TestGarbageCollector_DeletingSnapshotRetriesCatalogCleanupFailure(t *testing.T) {
	ctx := t.Context()
	catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := snapshot.NewSnapshotMeta(ctx, catalog, cm)
	require.NoError(t, err)
	defer sm.Close()
	gc := NewGarbageCollector(nil, nil, GcOption{Cli: cm, SnapshotMeta: sm})
	defer gc.Close()
	info := &datapb.SnapshotInfo{Id: 5000, CollectionId: 100, State: datapb.SnapshotState_SnapshotStateDeleting}
	require.NoError(t, catalog.SaveSnapshot(ctx, info))
	manifestDir, metadataPath := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 5000)
	manifestPath := snapshotstorage.GetSegmentManifestPath(manifestDir, 1000)
	for _, file := range []string{manifestPath, metadataPath} {
		require.NoError(t, cm.Write(ctx, file, []byte("data")))
	}

	metadataRemoved := false
	var removeOrigin func(*storage.LocalChunkManager, context.Context, string) error
	removePatch := mockey.Mock((*storage.LocalChunkManager).Remove).Origin(&removeOrigin).To(
		func(cm *storage.LocalChunkManager, ctx context.Context, file string) error {
			if file == metadataPath {
				if metadataRemoved {
					return merr.WrapErrIoKeyNotFound(file)
				}
				if err := removeOrigin(cm, ctx, file); err != nil {
					return err
				}
				metadataRemoved = true
				return nil
			}
			return removeOrigin(cm, ctx, file)
		}).Build()
	defer removePatch.UnPatch()

	cleanupFailedOnce := false
	var cleanupOrigin func(*snapshot.SnapshotMeta, context.Context, *datapb.SnapshotInfo) error
	cleanupPatch := mockey.Mock((*snapshot.SnapshotMeta).CleanupDeletingSnapshot).Origin(&cleanupOrigin).To(
		func(sm *snapshot.SnapshotMeta, ctx context.Context, snap *datapb.SnapshotInfo) error {
			if !cleanupFailedOnce {
				cleanupFailedOnce = true
				return assert.AnError
			}
			return cleanupOrigin(sm, ctx, snap)
		}).Build()
	defer cleanupPatch.UnPatch()

	gc.recycleSnapshots(ctx, nil)
	rows, err := sm.GetDeletingSnapshots(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 1, "retain the marker when catalog cleanup fails")
	assert.NoFileExists(t, manifestPath)
	assert.NoFileExists(t, metadataPath)

	gc.recycleSnapshots(ctx, nil)
	rows, err = catalog.ListSnapshots(ctx)
	require.NoError(t, err)
	assert.Empty(t, rows, "retry must remove the marker even when metadata is already gone")
}

func TestGarbageCollector_PendingSnapshotTrailingSlashPreservesNeighbor(t *testing.T) {
	ctx := t.Context()
	catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm, err := snapshot.NewSnapshotMeta(ctx, catalog, cm)
	require.NoError(t, err)
	defer sm.Close()
	gc := NewGarbageCollector(nil, nil, GcOption{Cli: cm, SnapshotMeta: sm})
	defer gc.Close()

	info := &datapb.SnapshotInfo{
		Id:               5000,
		CollectionId:     100,
		State:            datapb.SnapshotState_SnapshotStatePending,
		PendingStartTime: 1,
	}
	require.NoError(t, catalog.SaveSnapshot(ctx, info))

	manifestDir, metadataPath := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 5000)
	manifestPath := snapshotstorage.GetSegmentManifestPath(manifestDir, 1000)
	neighborManifestDir, neighborMetadataPath := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 50001)
	neighborManifestPath := snapshotstorage.GetSegmentManifestPath(neighborManifestDir, 1000)
	for _, file := range []string{manifestPath, metadataPath, neighborManifestPath, neighborMetadataPath} {
		require.NoError(t, cm.Write(ctx, file, []byte("data")))
	}

	gc.recycleSnapshots(ctx, nil)

	rows, err := catalog.ListSnapshots(ctx)
	require.NoError(t, err)
	assert.Empty(t, rows)
	assert.NoFileExists(t, manifestPath)
	assert.NoFileExists(t, metadataPath)
	assert.FileExists(t, neighborManifestPath, "neighboring snapshot directory with shared prefix must survive pending cleanup")
	assert.FileExists(t, neighborMetadataPath)
}

func TestRecycleDroppedSegmentsDuringRestore(t *testing.T) {
	ctx := t.Context()
	mt, dm, err := newMemoryMetaWithSnapshot(t)
	require.NoError(t, err)
	for _, id := range []int64{1, 2} {
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: id, PartitionID: 10, InsertChannel: "ch1",
			State: commonpb.SegmentState_Dropped, StorageVersion: storage.StorageV3,
			DroppedAt: uint64(time.Now().Add(-time.Hour).UnixNano()),
		})))
	}
	mt.HasActiveCopySegmentJob = func(id int64) bool { return id == 1 }
	gc := NewTestGarbageCollector(mt, meta.NewMockHandler(), GcTestDomainOption(dm, GcOption{
		Cli: storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())),
	}))
	gc.RecycleDroppedSegments(ctx, nil)
	require.NotNil(t, mt.GetSegment(ctx, 1))
	require.Nil(t, mt.GetSegment(ctx, 2))
	mt.HasActiveCopySegmentJob = nil
	gc.RecycleDroppedSegments(ctx, nil)
	require.Nil(t, mt.GetSegment(ctx, 1))
}

type pendingSnapshotTestBroker struct {
	broker2.Broker
}

func (*pendingSnapshotTestBroker) HasCollection(context.Context, int64) (bool, error) {
	return true, nil
}

func TestGarbageCollector_PendingSnapshotConcurrencyAndAmbiguousCommit(t *testing.T) {
	paramtable.Init()
	oldTimeout := paramtable.Get().DataCoordCfg.SnapshotPendingTimeout.SwapTempValue("0")
	defer paramtable.Get().DataCoordCfg.SnapshotPendingTimeout.SwapTempValue(oldTimeout)

	newEnv := func(t *testing.T) (*datacoord.Catalog, *storage.LocalChunkManager, *snapshot.SnapshotMeta, *GarbageCollector) {
		ctx := t.Context()
		cat := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		sm, err := snapshot.NewSnapshotMeta(ctx, cat, cm)
		require.NoError(t, err)
		gc := NewGarbageCollector(nil, nil, GcOption{Cli: cm, SnapshotMeta: sm, Broker: &pendingSnapshotTestBroker{}})
		t.Cleanup(func() { gc.Close(); sm.Close() })
		return cat, cm, sm, gc
	}
	newData := func(name string) *snapshotstorage.SnapshotData {
		return &snapshotstorage.SnapshotData{
			SnapshotInfo: &datapb.SnapshotInfo{Id: 5000, CollectionId: 100, Name: name},
			Collection:   &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "c100"}},
			Segments:     []*datapb.SegmentDescription{{SegmentId: 1000}},
		}
	}

	t.Run("active_save_skipped_without_blocking_and_commits", func(t *testing.T) {
		ctx := t.Context()
		cat, cm, sm, gc := newEnv(t)
		inWrite, releaseWrite := make(chan struct{}), make(chan struct{})
		var origSave func(*snapshotstorage.SnapshotWriter, context.Context, *snapshotstorage.SnapshotData) (string, error)
		p := mockey.Mock((*snapshotstorage.SnapshotWriter).Save).Origin(&origSave).To(
			func(w *snapshotstorage.SnapshotWriter, callCtx context.Context, data *snapshotstorage.SnapshotData) (string, error) {
				close(inWrite)
				<-releaseWrite
				return origSave(w, callCtx, data)
			}).Build()
		defer p.UnPatch()

		saveDone := make(chan error, 1)
		go func() { saveDone <- sm.SaveSnapshot(ctx, newData("active")) }()
		<-inWrite
		gc.recycleSnapshots(ctx, nil) // Skips busy writer without blocking.
		close(releaseWrite)
		require.NoError(t, <-saveDone)

		gc.recycleSnapshots(ctx, nil)
		stored, exists, err := cat.GetSnapshot(ctx, 100, 5000)
		require.NoError(t, err)
		require.True(t, exists && stored.GetState() == datapb.SnapshotState_SnapshotStateCommitted)
		manifestDir, metaPath := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 5000)
		require.FileExists(t, snapshotstorage.GetSegmentManifestPath(manifestDir, 1000))
		require.FileExists(t, metaPath)
	})

	t.Run("ambiguous_commit_reply_lost_not_cleaned", func(t *testing.T) {
		ctx := t.Context()
		cat, cm, sm, gc := newEnv(t)
		var capturedPending *datapb.SnapshotInfo
		func() {
			var origSave func(*datacoord.Catalog, context.Context, *datapb.SnapshotInfo) error
			pSave := mockey.Mock((*datacoord.Catalog).SaveSnapshot).Origin(&origSave).To(
				func(c *datacoord.Catalog, callCtx context.Context, info *datapb.SnapshotInfo) error {
					if info.GetState() == datapb.SnapshotState_SnapshotStatePending {
						capturedPending = proto.Clone(info).(*datapb.SnapshotInfo)
						return origSave(c, callCtx, info)
					}
					if err := origSave(c, callCtx, info); err != nil {
						return err
					}
					return context.DeadlineExceeded
				}).Build()
			defer pSave.UnPatch()
			require.ErrorIs(t, sm.SaveSnapshot(ctx, newData("lost_reply")), context.DeadlineExceeded)
		}()
		require.NotNil(t, capturedPending)
		_, inMem := sm.SnapshotID2Info.Get(5000)
		require.False(t, inMem)

		pPending := mockey.Mock((*snapshot.SnapshotMeta).GetPendingSnapshots).Return([]*datapb.SnapshotInfo{capturedPending}, nil).Build()
		defer pPending.UnPatch()
		gc.recycleSnapshots(ctx, nil)
		stored, exists, err := cat.GetSnapshot(ctx, 100, 5000)
		require.NoError(t, err)
		require.True(t, exists && stored.GetState() == datapb.SnapshotState_SnapshotStateCommitted)
		_, metaPath := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 5000)
		require.FileExists(t, metaPath)
	})

	t.Run("failed_save_fenced_during_write_and_converges_after_io_retry", func(t *testing.T) {
		ctx := t.Context()
		cat, cm, sm, gc := newEnv(t)
		inWrite, releaseWrite := make(chan struct{}), make(chan struct{})
		manifestDir, metaPath := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 5000)
		manifestPath := snapshotstorage.GetSegmentManifestPath(manifestDir, 1000)

		func() {
			var origSave func(*snapshotstorage.SnapshotWriter, context.Context, *snapshotstorage.SnapshotData) (string, error)
			pWrite := mockey.Mock((*snapshotstorage.SnapshotWriter).Save).Origin(&origSave).To(
				func(w *snapshotstorage.SnapshotWriter, callCtx context.Context, data *snapshotstorage.SnapshotData) (string, error) {
					close(inWrite)
					<-releaseWrite
					return origSave(w, callCtx, data)
				}).Build()
			defer pWrite.UnPatch()
			var origCatalogSave func(*datacoord.Catalog, context.Context, *datapb.SnapshotInfo) error
			pPhase2Err := mockey.Mock((*datacoord.Catalog).SaveSnapshot).Origin(&origCatalogSave).To(
				func(c *datacoord.Catalog, callCtx context.Context, info *datapb.SnapshotInfo) error {
					if info.GetState() == datapb.SnapshotState_SnapshotStateCommitted {
						return context.Canceled
					}
					return origCatalogSave(c, callCtx, info)
				}).Build()
			defer pPhase2Err.UnPatch()

			saveDone := make(chan error, 1)
			go func() { saveDone <- sm.SaveSnapshot(ctx, newData("failed_phase2")) }()
			<-inWrite
			// GC while writer is active must skip and keep the PENDING marker intact.
			gc.recycleSnapshots(ctx, nil)
			close(releaseWrite)
			require.ErrorIs(t, <-saveDone, context.Canceled)
		}()

		// First post-failure GC hits transient S3 error and retains PENDING for retry.
		func() {
			pFail := mockey.Mock((*storage.LocalChunkManager).RemoveWithPrefix).Return(errors.New("transient s3 err")).Build()
			defer pFail.UnPatch()
			gc.recycleSnapshots(ctx, nil)
		}()
		stored, exists, err := cat.GetSnapshot(ctx, 100, 5000)
		require.NoError(t, err)
		require.True(t, exists && stored.GetState() == datapb.SnapshotState_SnapshotStatePending)
		require.FileExists(t, manifestPath)
		require.FileExists(t, metaPath)

		// Next GC cycle removes both S3 files and the catalog marker with zero leak.
		gc.recycleSnapshots(ctx, nil)
		_, exists, err = cat.GetSnapshot(ctx, 100, 5000)
		require.NoError(t, err)
		require.False(t, exists)
		require.NoFileExists(t, manifestPath)
		require.NoFileExists(t, metaPath)
	})

	t.Run("partial_prefix_delete_not_found_retains_pending_and_retries_remaining_object", func(t *testing.T) {
		ctx := t.Context()
		cat, cm, _, gc := newEnv(t)
		pending := &datapb.SnapshotInfo{Id: 5000, CollectionId: 100, Name: "partial_404", State: datapb.SnapshotState_SnapshotStatePending, PendingStartTime: 1}
		require.NoError(t, cat.SaveSnapshot(ctx, pending))
		manifestDir, metaPath := snapshotstorage.GetSnapshotPaths(cm.RootPath(), 100, 5000)
		manifestA := snapshotstorage.GetSegmentManifestPath(manifestDir, 1000)
		manifestB := snapshotstorage.GetSegmentManifestPath(manifestDir, 1001)
		require.NoError(t, cm.Write(ctx, manifestA, []byte("a")))
		require.NoError(t, cm.Write(ctx, manifestB, []byte("b")))
		require.NoError(t, cm.Write(ctx, metaPath, []byte("meta")))

		func() {
			pPartial := mockey.Mock((*storage.LocalChunkManager).RemoveWithPrefix).To(
				func(c *storage.LocalChunkManager, callCtx context.Context, _ string) error {
					require.NoError(t, c.Remove(callCtx, manifestA))
					return merr.WrapErrIoKeyNotFound(manifestA)
				}).Build()
			defer pPartial.UnPatch()
			gc.recycleSnapshots(ctx, nil)
		}()
		stored, exists, err := cat.GetSnapshot(ctx, 100, 5000)
		require.NoError(t, err)
		require.True(t, exists && stored.GetState() == datapb.SnapshotState_SnapshotStatePending)
		require.NoFileExists(t, manifestA)
		require.FileExists(t, manifestB)
		require.FileExists(t, metaPath)

		gc.recycleSnapshots(ctx, nil)
		_, exists, err = cat.GetSnapshot(ctx, 100, 5000)
		require.NoError(t, err)
		require.False(t, exists)
		require.NoFileExists(t, manifestB)
		require.NoFileExists(t, metaPath)
	})
}

func TestGarbageCollectorIsPaused(t *testing.T) {
	bareGC := &GarbageCollector{}
	assert.False(t, bareGC.IsPaused(1))
	assert.False(t, bareGC.IsPaused(-1))

	gc := &GarbageCollector{
		pauseUntil:       NewGCPauseRecords(),
		pausedCollection: typeutil.NewConcurrentMap[int64, *gcPauseRecords](),
	}
	assert.False(t, gc.IsPaused(1))
	assert.False(t, gc.IsPaused(-1))

	coll := NewGCPauseRecords()
	_, err := coll.Insert("t", time.Now().Add(time.Hour))
	require.NoError(t, err)
	gc.pausedCollection.Insert(1, coll)
	assert.True(t, gc.IsPaused(1))
	assert.False(t, gc.IsPaused(2))
	assert.True(t, gc.IsPaused(-1), "orphan GC pause check fails closed when any collection is paused")

	gc.pausedCollection.Remove(1)
	assert.False(t, gc.IsPaused(-1))

	_, err = gc.pauseUntil.Insert("t", time.Now().Add(time.Hour))
	require.NoError(t, err)
	assert.True(t, gc.IsPaused(2), "a global pause covers every collection")
	assert.True(t, gc.IsPaused(-1), "a global pause covers orphan GC")
}

func saveGCProtection(t *testing.T, gc *GarbageCollector, segmentID int64) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, gc.Option.SnapshotMeta.SaveSnapshot(ctx, &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Id: 1, CollectionId: 100, Name: "pin"},
		Collection:   &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "c100"}},
		Segments:     []*datapb.SegmentDescription{{SegmentId: segmentID}},
	}))
	require.True(t, gc.Option.SnapshotMeta.IsSegmentGCBlocked(100, segmentID))
}

func newGCProtectionFixture(t *testing.T) (*meta.Meta, *snapshot.SnapshotTestMetas, storage.ChunkManager) {
	t.Helper()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	dm := &snapshot.SnapshotTestMetas{}
	mt, err := meta.NewMemoryMetaWithLoader(t, func(catalog metastore.DataCoordCatalog, _ storage.ChunkManager) meta.DomainMetaLoader {
		return snapshot.WithSnapshotTestMetas(dm)(catalog, cm)
	})
	require.NoError(t, err)
	t.Cleanup(dm.SnapshotMeta.Close)
	return mt, dm, cm
}

func TestGarbageCollector_OwnerFromPathAndLiveJSONStats(t *testing.T) {
	// Root prefix stripping agrees with path.Join across empty, root, and named roots.
	for _, tc := range []struct {
		root, file, wantRel string
		wantOK              bool
	}{
		{"files", "files/delta_log/100/10/1000/4", "delta_log/100/10/1000/4", true},
		{"files/", "files/delta_log/100/10/1000/4", "delta_log/100/10/1000/4", true},
		{"files", "other/delta_log/100/10/1000/4", "", false},
		{"", "delta_log/100/10/1000/4", "delta_log/100/10/1000/4", true},
		{"", "/delta_log/100/10/1000/4", "", false},
		{"/", "/delta_log/100/10/1000/4", "delta_log/100/10/1000/4", true},
		{"/", "delta_log/100/10/1000/4", "", false},
	} {
		rel, ok := stripGCRootPrefix(tc.root, tc.file)
		assert.Equal(t, tc.wantOK, ok, "%q / %q", tc.root, tc.file)
		if tc.wantOK {
			assert.Equal(t, tc.wantRel, rel, "%q / %q", tc.root, tc.file)
		}
	}

	// Valid owners for every GC path family.
	for _, tc := range []struct {
		fn       func(string, string) (int64, int64, error)
		root     string
		file     string
		wantColl int64
		wantSeg  int64
	}{
		{parseBinlogOwner, "files", "files/insert_log/100/10/1000/101/1", 100, 1000},
		{parseBinlogOwner, "files/", "files/stats_log/100/10/1000/101/2", 100, 1000},
		{parseBinlogOwner, "files", "files/bm25_stats/100/10/1000/101/3", 100, 1000},
		{parseBinlogOwner, "files", "files/delta_log/100/10/1000/4", 100, 1000},
		{parseV3Owner, "files", "files/insert_log/100/10/1000/_data/0.parquet", 100, 1000},
		{parseAuxIndexOwner, "files", "files/text_log/5000/1/100/10/1000/101/file", 100, 1000},
		{parseAuxIndexOwner, "files", "files/json_key_index_log/5001/1/100/10/1000/101/file", 100, 1000},
		{parseJSONStatsOwner, "files", "files/json_stats/2/5002/1/100/10/1000/101/file", 100, 1000},
		{parseJSONStatsOwner, "", "json_stats/2/5002/1/100/10/1000/101/file", 100, 1000},
	} {
		coll, seg, err := tc.fn(tc.root, tc.file)
		require.NoError(t, err, tc.file)
		assert.Equal(t, tc.wantColl, coll, tc.file)
		assert.Equal(t, tc.wantSeg, seg, tc.file)
	}

	// Malformed, wrong-root, wrong-family, or non-positive collection IDs fail closed.
	for _, tc := range []struct {
		fn   func(string, string) (int64, int64, error)
		root string
		file string
	}{
		{parseBinlogOwner, "files", "other/delta_log/100/10/1000/4"},
		{parseBinlogOwner, "files", "files/delta_log/100/10/1000"},
		{parseBinlogOwner, "files", "files/insert_log/100/10/1000/101"},
		{parseBinlogOwner, "files", "files/unknown/100/10/1000/101/1"},
		{parseBinlogOwner, "files", "files/delta_log/0/10/1000/4"},
		{parseBinlogOwner, "files", "files/delta_log/bad/10/1000/4"},
		{parseBinlogOwner, "files", "files/delta_log/100/10/-1/4"},
		{parseV3Owner, "files", "other/insert_log/100/10/1000/_data/file"},
		{parseV3Owner, "files", "files/delta_log/100/10/1000/4"},
		{parseAuxIndexOwner, "files", "other/text_log/5000/1/100/10/1000/101/file"},
		{parseAuxIndexOwner, "files", "files/unknown/5000/1/100/10/1000/101/file"},
		{parseJSONStatsOwner, "files", "other/json_stats/2/5002/1/100/10/1000/101/file"},
		{parseJSONStatsOwner, "", "/json_stats/2/5002/1/100/10/1000/101/file"},
		{parseJSONStatsOwner, "files", "files/json_stats/2/5002/1"},
		{parseJSONStatsOwner, "files", "files/json_stats/2/5000/1/bad/10/1000/101/file"},
	} {
		_, _, err := tc.fn(tc.root, tc.file)
		assert.Error(t, err, "%q / %q", tc.root, tc.file)
	}

	fullPath := "files/json_stats/2/5002/1/100/10/1000/102/meta.json"
	seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1000, CollectionID: 100, PartitionID: 10,
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{
			100: {FieldID: 100, BuildID: 5000, Version: 1, JsonKeyStatsDataFormat: 0, Files: []string{"legacy"}},
			101: {FieldID: 101, BuildID: 5001, Version: 1, JsonKeyStatsDataFormat: 1, Files: []string{"fmt1_file"}},
			102: {FieldID: 102, BuildID: 5002, Version: 1, JsonKeyStatsDataFormat: 2, Files: []string{fullPath}},
		},
	})
	assert.True(t, isLiveJSONStatsFile(seg, "files", "files/json_stats/1/5001/1/100/10/1000/101/fmt1_file"))
	assert.True(t, isLiveJSONStatsFile(seg, "files", fullPath))
	assert.False(t, isLiveJSONStatsFile(seg, "files", "files/json_stats/1/5001/1/100/10/1000/101/other"))

	// Nil segment blocks stats GC conservatively.
	bareGC := &GarbageCollector{}
	assert.True(t, bareGC.blocksStats(nil))
}

func TestGarbageCollector_SnapshotImportGCProtection(t *testing.T) {
	ctx := t.Context()
	pauseCollection := func(t *testing.T, gc *GarbageCollector, collID int64) {
		t.Helper()
		records := NewGCPauseRecords()
		_, err := records.Insert("coll-pause", time.Now().Add(time.Hour))
		require.NoError(t, err)
		gc.pausedCollection.Insert(collID, records)
	}
	pauseGlobal := func(t *testing.T, gc *GarbageCollector) {
		t.Helper()
		_, err := gc.pauseUntil.Insert("global-pause", time.Now().Add(time.Hour))
		require.NoError(t, err)
	}

	// 1. All 7 RecycleUnusedBinlogFiles scanners must retain files for
	// Importing segments (flag or state), pending snapshots, collection pause,
	// and global pause, while failing closed on malformed paths.
	for _, tc := range []struct {
		name         string
		state        commonpb.SegmentState
		importing    bool
		pending      bool
		collPaused   bool
		globalPaused bool
	}{
		{name: "importing_flag", state: commonpb.SegmentState_Flushed, importing: true},
		{name: "importing_state", state: commonpb.SegmentState_Importing},
		{name: "pending_snapshot", state: commonpb.SegmentState_Flushed, pending: true},
		{name: "collection_pause", state: commonpb.SegmentState_Flushed, collPaused: true},
		{name: "global_pause", state: commonpb.SegmentState_Flushed, globalPaused: true},
	} {
		t.Run("binlogs/"+tc.name, func(t *testing.T) {
			mt, dm, cm := newGCProtectionFixture(t)
			require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 1000, CollectionID: 100, PartitionID: 10,
				State: tc.state, IsImporting: tc.importing,
				JsonKeyStats: map[int64]*datapb.JsonKeyStats{
					109: {FieldID: 109, BuildID: 5009, Version: 1, JsonKeyStatsDataFormat: 1, Files: []string{"meta.json"}},
				},
			})))
			gc := NewGarbageCollector(mt, nil, GcTestDomainOption(dm, GcOption{Cli: cm, MissingTolerance: time.Hour}))
			t.Cleanup(gc.Close)

			old := time.Now().Add(-2 * time.Hour)
			files := []string{
				"insert_log/100/10/1000/101/1",
				"stats_log/100/10/1000/101/2",
				"bm25_stats/100/10/1000/101/3",
				"delta_log/100/10/1000/4",
				"text_log/5000/1/100/10/1000/101/file",
				"json_key_index_log/5001/1/100/10/1000/101/file",
				"json_stats/2/5002/1/100/10/1000/101/file",
			}
			for i, key := range files {
				files[i] = path.Join(cm.RootPath(), key)
				require.NoError(t, cm.Write(ctx, files[i], []byte("data")))
				require.NoError(t, os.Chtimes(files[i], old, old))
			}
			liveFmt1 := path.Join(metautil.BuildJSONKeyStatsPrefix(cm.RootPath(), 1, 5009, 1, 100, 10, 1000, 109), "meta.json")
			malformed := path.Join(cm.RootPath(), common.JSONStatsPath, "2/5000/1/bad/10/1000/101/file")
			for _, f := range []string{liveFmt1, malformed} {
				require.NoError(t, cm.Write(ctx, f, []byte("keep")))
				require.NoError(t, os.Chtimes(f, old, old))
			}

			if tc.pending {
				dm.SnapshotMeta.SetSnapshotPending(100)
			}
			if tc.collPaused {
				pauseCollection(t, gc, 100)
			}
			if tc.globalPaused {
				pauseGlobal(t, gc)
			}

			gc.RecycleUnusedBinlogFiles(ctx)
			for _, f := range append(files, liveFmt1, malformed) {
				assert.FileExists(t, f, "%s must retain %s", tc.name, f)
			}

			dm.SnapshotMeta.ClearSnapshotPending(100)
			gc.pausedCollection.Remove(100)
			gc.pauseUntil.Delete("global-pause")
			require.NoError(t, mt.UpdateSegmentsInfo(ctx,
				meta.UpdateIsImporting(1000, false),
				meta.UpdateStatusOperator(1000, commonpb.SegmentState_Flushed)))

			gc.RecycleUnusedBinlogFiles(ctx)
			assert.FileExists(t, files[0], "live segment insert_log remains valid")
			assert.FileExists(t, liveFmt1, "live format-1 json_stats file remains valid")
			assert.FileExists(t, malformed, "malformed json_stats path must fail closed in binlog scan")
			for _, f := range files[1:] {
				assert.NoFileExists(t, f, "unreferenced file should be reclaimed after %s ends", tc.name)
			}
		})
	}

	// 2. Global older-format JSON stats sweep must protect snapshot references,
	// pending snapshots, collection/global pause, importing segments, live
	// inventories, fresh orphans, malformed paths, and format-1 vs format-10.
	for _, tc := range []struct {
		name         string
		registerSeg  bool
		pending      bool
		pinned       bool
		collPaused   bool
		globalPaused bool
		importing    bool
		impState     bool
		live         bool
		fresh        bool
		tolerance    time.Duration
		format       int64
		keep         bool
	}{
		{name: "snapshot_ref_fmt2", registerSeg: true, pinned: true, format: 2, tolerance: time.Hour, keep: true},
		{name: "snapshot_ref_fmt1", registerSeg: true, pinned: true, format: 1, tolerance: time.Hour, keep: true},
		{name: "pending_snapshot", registerSeg: true, pending: true, format: 2, tolerance: time.Hour, keep: true},
		{name: "collection_pause", registerSeg: true, collPaused: true, format: 2, tolerance: time.Hour, keep: true},
		{name: "global_pause", registerSeg: true, globalPaused: true, format: 2, tolerance: time.Hour, keep: true},
		{name: "importing_flag", registerSeg: true, importing: true, format: 2, tolerance: time.Hour, keep: true},
		{name: "importing_state", registerSeg: true, impState: true, format: 2, tolerance: time.Hour, keep: true},
		{name: "live_fmt2", registerSeg: true, live: true, format: 2, tolerance: time.Hour, keep: true},
		{name: "live_fmt1", registerSeg: true, live: true, format: 1, tolerance: time.Hour, keep: true},
		{name: "fresh_orphan", registerSeg: true, fresh: true, format: 2, tolerance: time.Hour, keep: true},
		{name: "old_orphan_positive_tolerance", registerSeg: true, format: 2, tolerance: time.Hour},
		{name: "orphan_zero_tolerance", registerSeg: true, format: 2, tolerance: 0},
		{name: "prefix_boundary_fmt10", registerSeg: true, format: 10, tolerance: time.Hour, keep: true},
		{name: "unregistered_coll_paused", collPaused: true, format: 2, tolerance: time.Hour, keep: true},
		{name: "unregistered_global_paused", globalPaused: true, format: 2, tolerance: time.Hour, keep: true},
		{name: "unregistered_pending", pending: true, format: 2, tolerance: time.Hour, keep: true},
		{name: "unregistered_pinned", pinned: true, format: 2, tolerance: time.Hour, keep: true},
		{name: "unregistered_expired", format: 2, tolerance: time.Hour},
	} {
		t.Run("json_stats_global/"+tc.name, func(t *testing.T) {
			mt, dm, cm := newGCProtectionFixture(t)
			if tc.registerSeg {
				var stats map[int64]*datapb.JsonKeyStats
				if tc.live {
					stats = map[int64]*datapb.JsonKeyStats{101: {
						FieldID: 101, BuildID: 5000, Version: 1, JsonKeyStatsDataFormat: tc.format, Files: []string{"file"},
					}}
				}
				state := commonpb.SegmentState_Flushed
				if tc.impState {
					state = commonpb.SegmentState_Importing
				}
				require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID: 1000, CollectionID: 100, PartitionID: 10, State: state,
					IsImporting: tc.importing, JsonKeyStats: stats,
				})))
			}
			require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 2000, CollectionID: 200, PartitionID: 20, State: commonpb.SegmentState_Flushed,
				JsonKeyStats: map[int64]*datapb.JsonKeyStats{101: {FieldID: 101, BuildID: 6000, Version: 1, JsonKeyStatsDataFormat: 3}},
			})))
			gc := NewGarbageCollector(mt, nil, GcTestDomainOption(dm, GcOption{Cli: cm, MissingTolerance: tc.tolerance}))
			t.Cleanup(gc.Close)

			file := path.Join(metautil.BuildJSONKeyStatsPrefix(cm.RootPath(), tc.format, 5000, 1, 100, 10, 1000, 101), "file")
			require.NoError(t, cm.Write(ctx, file, []byte("data")))
			if !tc.fresh {
				old := time.Now().Add(-2 * time.Hour)
				require.NoError(t, os.Chtimes(file, old, old))
			}
			if tc.pending {
				dm.SnapshotMeta.SetSnapshotPending(100)
			}
			if tc.pinned {
				saveGCProtection(t, gc, 1000)
			}
			if tc.collPaused {
				pauseCollection(t, gc, 100)
			}
			if tc.globalPaused {
				pauseGlobal(t, gc)
			}
			gc.RecycleUnusedJSONStatsFiles(ctx, nil)
			if tc.keep {
				assert.FileExists(t, file, tc.name)
			} else {
				assert.NoFileExists(t, file, tc.name)
			}
		})
	}

	t.Run("json_stats_global/malformed_paths", func(t *testing.T) {
		mt, dm, cm := newGCProtectionFixture(t)
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 2000, CollectionID: 200, PartitionID: 20, State: commonpb.SegmentState_Flushed,
			JsonKeyStats: map[int64]*datapb.JsonKeyStats{101: {FieldID: 101, BuildID: 6000, Version: 1, JsonKeyStatsDataFormat: 3}},
		})))
		gc := NewGarbageCollector(mt, nil, GcTestDomainOption(dm, GcOption{Cli: cm, MissingTolerance: 0}))
		t.Cleanup(gc.Close)

		malformed := path.Join(cm.RootPath(), common.JSONStatsPath, "2/bad/path")
		badColl := path.Join(cm.RootPath(), common.JSONStatsPath, "2/5000/1/bad/10/1000/101/file")
		old := time.Now().Add(-2 * time.Hour)
		for _, f := range []string{malformed, badColl} {
			require.NoError(t, cm.Write(ctx, f, []byte("bad")))
			require.NoError(t, os.Chtimes(f, old, old))
		}
		gc.RecycleUnusedJSONStatsFiles(ctx, nil)
		gc.RecycleUnusedBinlogFiles(ctx)
		assert.FileExists(t, malformed, "unparsable json_stats path must fail closed")
		assert.FileExists(t, badColl, "malformed collectionID path must fail closed in both JSON stats and binlog scans")
	})

	// 3. Per-segment lower-version auxiliary cleaners (text, json_stats, json_index)
	// must honor Importing, MissingTolerance, collection/global pause, and snapshots.
	t.Run("aux_index_cleaners", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			state        commonpb.SegmentState
			fresh        bool
			collPaused   bool
			globalPaused bool
			pending      bool
			pinned       bool
			wantRemoved  bool
		}{
			{name: "importing", state: commonpb.SegmentState_Importing},
			{name: "fresh", state: commonpb.SegmentState_Flushed, fresh: true},
			{name: "collection_pause", state: commonpb.SegmentState_Flushed, collPaused: true},
			{name: "global_pause", state: commonpb.SegmentState_Flushed, globalPaused: true},
			{name: "pending_snapshot", state: commonpb.SegmentState_Flushed, pending: true},
			{name: "pinned_snapshot", state: commonpb.SegmentState_Flushed, pinned: true},
			{name: "reclaim", state: commonpb.SegmentState_Flushed, wantRemoved: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mt, dm, cm := newGCProtectionFixture(t)
				require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID: 1000, CollectionID: 100, PartitionID: 10, State: tc.state,
					TextStatsLogs: map[int64]*datapb.TextIndexStats{
						101: {FieldID: 101, BuildID: 5000, Version: 2, Files: []string{"v2"}},
					},
					JsonKeyStats: map[int64]*datapb.JsonKeyStats{
						102: {FieldID: 102, BuildID: 5001, Version: 2, JsonKeyStatsDataFormat: 2, Files: []string{"v2"}},
					},
				})))
				gc := NewGarbageCollector(mt, nil, GcTestDomainOption(dm, GcOption{Cli: cm, MissingTolerance: time.Hour}))
				t.Cleanup(gc.Close)

				files := []string{
					path.Join(metautil.BuildTextIndexPrefix(cm.RootPath(), 5000, 1, 100, 10, 1000, 101), "old"),
					path.Join(metautil.BuildJSONKeyStatsPrefix(cm.RootPath(), 2, 5001, 1, 100, 10, 1000, 102), "old"),
					path.Join(cm.RootPath(), common.JSONIndexPath, "5001/1/100/10/1000/102/old"),
				}
				old := time.Now().Add(-2 * time.Hour)
				for _, f := range files {
					require.NoError(t, cm.Write(ctx, f, []byte("data")))
					if !tc.fresh {
						require.NoError(t, os.Chtimes(f, old, old))
					}
				}
				if tc.collPaused {
					pauseCollection(t, gc, 100)
				}
				if tc.globalPaused {
					pauseGlobal(t, gc)
				}
				if tc.pending {
					dm.SnapshotMeta.SetSnapshotPending(100)
				}
				if tc.pinned {
					saveGCProtection(t, gc, 1000)
				}

				gc.RecycleUnusedTextIndexFiles(ctx, nil)
				gc.RecycleUnusedJSONStatsFiles(ctx, nil)
				gc.RecycleUnusedJSONIndexFiles(ctx, nil)
				for _, f := range files {
					if tc.wantRemoved {
						assert.NoFileExists(t, f)
					} else {
						assert.FileExists(t, f)
					}
				}
			})
		}
	})

	// 4. Legacy V0 (known and missing builds) and V1 recyclers honor
	// collection pause, global pause, and pending snapshot via blocksBuild.
	t.Run("index_recyclers_pause_and_pending", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			collPaused   bool
			globalPaused bool
			pending      bool
		}{
			{name: "collection_pause", collPaused: true},
			{name: "global_pause", globalPaused: true},
			{name: "pending_snapshot", pending: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mt, dm, cm := newGCProtectionFixture(t)
				legacyIM := dm.IndexMeta
				legacyIM.SegmentBuildInfo.Add(&model.SegmentIndex{
					BuildID: 2000, CollectionID: 100, PartitionID: 10, SegmentID: 1000,
					IndexVersion: 2, IndexStorePathVersion: 0, IndexState: commonpb.IndexState_Finished,
					IndexFileKeys: []string{"live"},
				})
				gc := NewGarbageCollector(mt, nil, GcOption{
					Cli: cm, IndexMeta: legacyIM, SnapshotMeta: dm.SnapshotMeta, MissingTolerance: 0,
				})
				t.Cleanup(gc.Close)

				v0Old := path.Join(cm.RootPath(), common.SegmentIndexV0Path, "2000/1/10/1000/old")
				v1Orphan := path.Join(cm.RootPath(), common.SegmentIndexV1Path, "100/10/1000/3000/1/orphan")
				v0Orphan := path.Join(cm.RootPath(), common.SegmentIndexV0Path, "4000/1/10/1000/orphan")
				files := []string{v0Old, v1Orphan, v0Orphan}
				old := time.Now().Add(-2 * time.Hour)
				for _, f := range files {
					require.NoError(t, cm.Write(ctx, f, []byte("data")))
					require.NoError(t, os.Chtimes(f, old, old))
				}

				if tc.collPaused {
					pauseCollection(t, gc, 100)
				}
				if tc.globalPaused {
					pauseGlobal(t, gc)
				}
				if tc.pending {
					dm.SnapshotMeta.SetSnapshotPending(100)
				}

				gc.RecycleUnusedIndexFilesV0(ctx)
				gc.recycleUnusedIndexFilesV1(ctx)
				for _, f := range files {
					assert.FileExists(t, f, "%s must retain %s", tc.name, f)
				}

				gc.pausedCollection.Remove(100)
				gc.pauseUntil.Delete("global-pause")
				dm.SnapshotMeta.ClearSnapshotPending(100)
				gc.RecycleUnusedIndexFilesV0(ctx)
				gc.recycleUnusedIndexFilesV1(ctx)
				for _, f := range files {
					assert.NoFileExists(t, f, "%s must reclaim %s once cleared", tc.name, f)
				}
			})
		}
	})
}

type noopLoadedSegmentsHandler struct {
	meta.Handler
}

func (*noopLoadedSegmentsHandler) ListLoadedSegments(context.Context) ([]int64, error) {
	return nil, nil
}

func TestGarbageCollector_PendingSnapshotProtectsDroppedL0Segment(t *testing.T) {
	ctx := t.Context()

	for _, tc := range []struct {
		name          string
		dropTolerance time.Duration
		droppedAge    time.Duration
		wantReclaimed bool
	}{
		{name: "zero_tolerance", dropTolerance: 0, droppedAge: time.Second, wantReclaimed: true},
		{name: "nonzero_not_expired", dropTolerance: time.Hour, droppedAge: time.Second, wantReclaimed: false},
		{name: "default_expired", dropTolerance: 3 * time.Hour, droppedAge: 4 * time.Hour, wantReclaimed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mt, dm, cm := newGCProtectionFixture(t)
			rootPatch := mockey.Mock(binlog.GetRootPath).Return(cm.RootPath()).Build()
			defer rootPatch.UnPatch()

			const collID, partID, segID, logID = int64(100), int64(10), int64(2001), int64(7001)
			deltaPath := metautil.BuildDeltaLogPath(cm.RootPath(), collID, partID, segID, logID)
			require.NoError(t, cm.Write(ctx, deltaPath, []byte("l0-delta")))
			require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID:            segID,
				CollectionID:  collID,
				PartitionID:   partID,
				InsertChannel: "by-dev-rootcoord-dml_0_100v0",
				State:         commonpb.SegmentState_Dropped,
				Level:         datapb.SegmentLevel_L0,
				Compacted:     true,
				DroppedAt:     uint64(time.Now().Add(-tc.droppedAge).UnixNano()),
				DmlPosition:   &msgpb.MsgPosition{Timestamp: 500},
				Deltalogs:     []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogID: logID}}}},
			})))

			require.NoError(t, mt.UpdateChannelCheckpoint(ctx, "by-dev-rootcoord-dml_0_100v0", &msgpb.MsgPosition{Timestamp: 1000, MsgID: []byte{1}}))
			gc := NewGarbageCollector(mt, &noopLoadedSegmentsHandler{}, GcOption{
				Cli:              cm,
				IndexMeta:        dm.IndexMeta,
				SnapshotMeta:     dm.SnapshotMeta,
				DropTolerance:    tc.dropTolerance,
				MissingTolerance: 0,
			})
			t.Cleanup(gc.Close)

			// Pending snapshot blocks both sweep and direct RecycleDroppedSegment.
			dm.SnapshotMeta.SetSnapshotPending(collID)
			gc.RecycleDroppedSegments(ctx, nil)
			gc.RecycleDroppedSegment(ctx, segID, mt.GetSegment(ctx, segID))
			assert.FileExists(t, deltaPath)
			assert.NotNil(t, mt.GetSegment(ctx, segID))

			// Committed pin keeps the L0 segment after pending clears.
			saveGCProtection(t, gc, segID)
			dm.SnapshotMeta.ClearSnapshotPending(collID)
			gc.RecycleDroppedSegments(ctx, nil)
			assert.FileExists(t, deltaPath)
			assert.NotNil(t, mt.GetSegment(ctx, segID))

			// Collection pause and global pause both protect direct and sweep GC.
			require.NoError(t, dm.SnapshotMeta.DropSnapshot(ctx, collID, "pin"))
			records := NewGCPauseRecords()
			_, err := records.Insert("coll-pause", time.Now().Add(time.Hour))
			require.NoError(t, err)
			gc.pausedCollection.Insert(collID, records)
			gc.RecycleDroppedSegment(ctx, segID, mt.GetSegment(ctx, segID))
			assert.FileExists(t, deltaPath)
			gc.pausedCollection.Remove(collID)

			_, err = gc.pauseUntil.Insert("global-pause", time.Now().Add(time.Hour))
			require.NoError(t, err)
			gc.RecycleDroppedSegments(ctx, nil)
			gc.RecycleDroppedSegment(ctx, segID, mt.GetSegment(ctx, segID))
			assert.FileExists(t, deltaPath)
			gc.pauseUntil.Delete("global-pause")

			// Once all protections clear, GC obeys DropTolerance.
			gc.RecycleDroppedSegments(ctx, nil)
			if tc.wantReclaimed {
				assert.NoFileExists(t, deltaPath)
				assert.Nil(t, mt.GetSegment(ctx, segID))
			} else {
				assert.FileExists(t, deltaPath)
				assert.NotNil(t, mt.GetSegment(ctx, segID))
			}
		})
	}
}
