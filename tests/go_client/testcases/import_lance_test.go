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

package testcases

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	miniogo "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

const (
	lanceImportRows    = 50000 // rows per write; one fragment spans many Lance pages
	lanceImportDeleted = 1000  // version 3 deletes ids below this
	lanceImportDim     = 8
)

// TestImportLanceFixedVersion bulk-imports one version of a real Lance dataset:
//
//	v1: ids [0, n)      v2: + ids [n, 2n)      v3: ids < 1000 deleted
//
// Importing v1 must return only v1's rows although later versions exist, and
// importing v3 must skip its deleted rows. It also checks that a null in a
// field with a default value is stored as the default, and that a null in a
// nullable field without one stays null. The external case puts the dataset
// in another bucket and imports it with storage.* source options.
func TestImportLanceFixedVersion(t *testing.T) {
	ctx := hp.CreateContext(t, 10*time.Minute)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	minioCfg := getMinIOConfig()
	minioClient, err := newMinIOClient(minioCfg)
	require.NoError(t, err)
	if exists, err := minioClient.BucketExists(ctx, minioCfg.bucket); err != nil || !exists {
		t.Skipf("MinIO bucket %q not accessible, skipping", minioCfg.bucket)
	}

	// Import paths are keys in the bucket; the dataset is a directory ending in .lance.
	writeDataset := func(bucket string) string {
		key := fmt.Sprintf("lance-import-e2e/%s.lance", common.GenRandomString("ds", 6))
		out, err := runPythonScript(t, "python3", "generate_lance_import_data.py",
			map[string]string{
				"MINIO_ADDRESS":    minioCfg.address,
				"MINIO_ACCESS_KEY": minioCfg.accessKey,
				"MINIO_SECRET_KEY": minioCfg.secretKey,
			},
			fmt.Sprintf("s3://%s/%s", bucket, key),
			"--rows", strconv.Itoa(lanceImportRows),
			"--deleted", strconv.Itoa(lanceImportDeleted),
			"--dim", strconv.Itoa(lanceImportDim))
		require.NoError(t, err, "generate lance data: %s", out)
		require.Contains(t, out, fmt.Sprintf("OK latest=3 v1=%d v2=%d v3=%d",
			lanceImportRows, 2*lanceImportRows, 2*lanceImportRows-lanceImportDeleted), out)
		t.Cleanup(func() {
			cleanupMinIOPrefix(context.Background(), minioClient, bucket, key+"/")
		})
		return key
	}
	datasetKey := writeDataset(minioCfg.bucket)

	// The external case reads from a bucket Milvus is not configured with.
	// Bucket names allow no underscores or upper case.
	externalBucket := strings.ToLower(strings.ReplaceAll(common.GenRandomString("lance-ext", 6), "_", "-"))
	require.NoError(t, minioClient.MakeBucket(ctx, externalBucket, miniogo.MakeBucketOptions{}))
	t.Cleanup(func() {
		_ = minioClient.RemoveBucket(context.Background(), externalBucket)
	})
	externalKey := writeDataset(externalBucket)
	externalOptions := map[string]string{
		"storage.endpoint":        minioCfg.address,
		"storage.bucket":          externalBucket,
		"storage.accessKeyID":     minioCfg.accessKey,
		"storage.secretAccessKey": minioCfg.secretKey,
		"storage.useSSL":          "false",
	}

	for _, tc := range []struct {
		name     string
		key      string
		options  map[string]string
		version  int
		wantRows int
		minID    int
	}{
		{name: "version_1", key: datasetKey, version: 1, wantRows: lanceImportRows, minID: 0},
		{name: "version_3", key: datasetKey, version: 3, wantRows: 2*lanceImportRows - lanceImportDeleted, minID: lanceImportDeleted},
		{
			name: "external_bucket_version_3", key: externalKey, options: externalOptions,
			version: 3, wantRows: 2*lanceImportRows - lanceImportDeleted, minID: lanceImportDeleted,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			collName := common.GenRandomString("import_lance", 6)
			schema := entity.NewSchema().WithName(collName).
				WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
				WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeDouble).
					WithNullable(true).WithDefaultValueDouble(-1)).
				WithField(entity.NewField().WithName("tag").WithDataType(entity.FieldTypeVarChar).
					WithMaxLength(16).WithNullable(true)).
				WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).
					WithDim(lanceImportDim))
			require.NoError(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema)))
			t.Cleanup(func() {
				_ = mc.DropCollection(context.Background(), client.NewDropCollectionOption(collName))
			})

			idxTask, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding",
				index.NewFlatIndex(entity.L2)))
			require.NoError(t, err)
			require.NoError(t, idxTask.Await(ctx))

			options := map[string]string{"lance_version": strconv.Itoa(tc.version)}
			for k, v := range tc.options {
				options[k] = v
			}
			baseURL, apiKey := snapshotImportRESTConfig()
			resp, err := snapshotImportDatabaseRequest(ctx, baseURL, apiKey, "default", "create", map[string]any{
				"collectionName": collName,
				"files":          [][]string{{tc.key}},
				"options":        options,
			})
			require.NoError(t, err)
			require.Zero(t, resp.Code, resp.Message)
			_, err = waitForSnapshotImportState(ctx, baseURL, apiKey, resp.Data.JobID, "Completed", 5*time.Minute)
			require.NoError(t, err)

			loadTask, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
			require.NoError(t, err)
			require.NoError(t, loadTask.Await(ctx))

			count := func(filter string) int64 {
				rs, err := mc.Query(ctx, client.NewQueryOption(collName).WithFilter(filter).
					WithOutputFields(common.QueryCountFieldName).WithConsistencyLevel(entity.ClStrong))
				require.NoError(t, err)
				n, err := rs.GetColumn(common.QueryCountFieldName).GetAsInt64(0)
				require.NoError(t, err)
				return n
			}
			lastID := tc.wantRows + tc.minID - 1
			require.EqualValues(t, tc.wantRows, count(""), "row count of version %d", tc.version)
			require.EqualValues(t, tc.wantRows, count(fmt.Sprintf("id >= %d && id <= %d", tc.minID, lastID)))
			require.Zero(t, count(fmt.Sprintf("id < %d", tc.minID)), "deleted rows must not be imported")

			// score is null on every 7th id in Lance; the field's default (-1) replaces it.
			require.Zero(t, count("score is null"))
			require.EqualValues(t, count("id % 7 == 0"), count("score == -1"))
			// tag is null on every 5th id and has no default, so it stays null.
			require.EqualValues(t, count("id % 5 == 0"), count("tag is null"))

			rs, err := mc.Query(ctx, client.NewQueryOption(collName).
				WithFilter(fmt.Sprintf("id == %d", lastID)).WithOutputFields("embedding").
				WithConsistencyLevel(entity.ClStrong))
			require.NoError(t, err)
			vec, err := rs.GetColumn("embedding").Get(0)
			require.NoError(t, err)
			want := make([]float32, lanceImportDim)
			for j := range want {
				want[j] = float32(lastID + j)
			}
			require.Equal(t, entity.FloatVector(want), vec)
		})
	}
}
