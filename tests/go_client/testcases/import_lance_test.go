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
	// Rows per write. milvus-storage reads a fragment 1024 rows at a time. Version 3 is
	// split into two import files, whose border is inside its second fragment.
	lanceImportRows    = 120000
	lanceImportDeleted = 1000 // version 3 deletes ids below this
	lanceImportOldRows = 3000 // rows per write in the old file format, which puts 1024 in a row group
	lanceImportDim     = 8
)

// TestImportLanceFixedVersion bulk-imports one version of a real Lance dataset:
//
//	v1: ids [0, n)      v2: + ids [n, 2n)      v3: ids < 1000 deleted
//
// Importing v1 must return only v1's rows although later versions exist, and
// importing v3 must skip its deleted rows. It also checks that a null in a
// field with a default value is stored as the default, and that a null in a
// nullable field without one stays null, that fields the dataset has no column
// for are filled, and that $meta is imported as the dynamic field. The external
// case puts the dataset in another bucket and imports it with storage.* source
// options. The last cases import a dataset in Lance's old file format, and a version
// that does not exist.
func TestImportLanceFixedVersion(t *testing.T) {
	ctx := hp.CreateContext(t, 20*time.Minute)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	minioCfg := getMinIOConfig()
	minioClient, err := newMinIOClient(minioCfg)
	require.NoError(t, err)
	if exists, err := minioClient.BucketExists(ctx, minioCfg.bucket); err != nil || !exists {
		t.Skipf("MinIO bucket %q not accessible, skipping", minioCfg.bucket)
	}

	// Import paths are keys in the bucket; the dataset is a directory ending in .lance.
	writeDataset := func(bucket string, rows int, args ...string) string {
		key := fmt.Sprintf("lance-import-e2e/%s.lance", common.GenRandomString("ds", 6))
		// Registered before the generator runs, so a failed check below does
		// not leak what it already wrote.
		t.Cleanup(func() {
			cleanupMinIOPrefix(context.Background(), minioClient, bucket, key+"/")
		})
		args = append([]string{
			fmt.Sprintf("s3://%s/%s", bucket, key),
			"--rows", strconv.Itoa(rows),
			"--deleted", strconv.Itoa(lanceImportDeleted),
			"--dim", strconv.Itoa(lanceImportDim),
		}, args...)
		out, err := runPythonScript(t, "python3", "generate_lance_import_data.py",
			map[string]string{
				"MINIO_ADDRESS":    minioCfg.address,
				"MINIO_ACCESS_KEY": minioCfg.accessKey,
				"MINIO_SECRET_KEY": minioCfg.secretKey,
			}, args...)
		require.NoError(t, err, "generate lance data: %s", out)
		require.Contains(t, out, fmt.Sprintf("OK latest=3 v1=%d v2=%d v3=%d",
			rows, 2*rows, 2*rows-lanceImportDeleted), out)
		return key
	}
	datasetKey := writeDataset(minioCfg.bucket, lanceImportRows)
	oldFormatKey := writeDataset(minioCfg.bucket, lanceImportOldRows, "--format", "legacy")

	// The external case reads from a bucket Milvus is not configured with.
	// Bucket names allow no underscores or upper case.
	externalBucket := strings.ToLower(strings.ReplaceAll(common.GenRandomString("lance-ext", 6), "_", "-"))
	require.NoError(t, minioClient.MakeBucket(ctx, externalBucket, miniogo.MakeBucketOptions{}))
	t.Cleanup(func() {
		_ = minioClient.RemoveBucket(context.Background(), externalBucket)
	})
	externalKey := writeDataset(externalBucket, lanceImportRows)
	externalOptions := map[string]string{
		"storage.endpoint":        minioCfg.address,
		"storage.bucket":          externalBucket,
		"storage.accessKeyID":     minioCfg.accessKey,
		"storage.secretAccessKey": minioCfg.secretKey,
		"storage.useSSL":          "false",
	}

	for _, tc := range []struct {
		name      string
		key       string
		options   map[string]string
		version   int
		wantFiles int // import files the version is split into
		wantRows  int
		minID     int
		oldFormat bool
		wantErr   string
	}{
		{name: "version_1", key: datasetKey, version: 1, wantFiles: 1, wantRows: lanceImportRows, minID: 0},
		{
			name: "version_3", key: datasetKey,
			version: 3, wantFiles: 2, wantRows: 2*lanceImportRows - lanceImportDeleted, minID: lanceImportDeleted,
		},
		{
			name: "external_bucket_version_3", key: externalKey, options: externalOptions,
			version: 3, wantFiles: 2, wantRows: 2*lanceImportRows - lanceImportDeleted, minID: lanceImportDeleted,
		},
		// milvus-storage cannot read this format once rows are deleted.
		{name: "old_file_format_version_2", key: oldFormatKey, version: 2, wantFiles: 1, wantRows: 2 * lanceImportOldRows, oldFormat: true},
		{name: "missing_version_99", key: datasetKey, version: 99, wantErr: "at version 99"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			collName := common.GenRandomString("import_lance", 6)
			schema := entity.NewSchema().WithName(collName).WithDynamicFieldEnabled(true).
				WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
				WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeDouble).
					WithNullable(true).WithDefaultValueDouble(-1)).
				WithField(entity.NewField().WithName("tag").WithDataType(entity.FieldTypeVarChar).
					WithMaxLength(16).WithNullable(true)).
				// The dataset has no column for these two.
				WithField(entity.NewField().WithName("note").WithDataType(entity.FieldTypeVarChar).
					WithMaxLength(16).WithNullable(true)).
				WithField(entity.NewField().WithName("level").WithDataType(entity.FieldTypeInt32).
					WithDefaultValueInt(3)).
				WithField(entity.NewField().WithName("doc").WithDataType(entity.FieldTypeJSON).WithNullable(true)).
				WithField(entity.NewField().WithName("labels").WithDataType(entity.FieldTypeArray).
					WithElementType(entity.FieldTypeVarChar).WithMaxCapacity(4).WithMaxLength(16).WithNullable(true)).
				WithField(entity.NewField().WithName("sparse").WithDataType(entity.FieldTypeSparseVector)).
				WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).
					WithDim(lanceImportDim))
			require.NoError(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema)))
			t.Cleanup(func() {
				_ = mc.DropCollection(context.Background(), client.NewDropCollectionOption(collName))
			})

			for field, idx := range map[string]index.Index{
				"embedding": index.NewFlatIndex(entity.L2), "sparse": index.NewSparseInvertedIndex(entity.IP, 0),
			} {
				idxTask, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, field, idx))
				require.NoError(t, err)
				require.NoError(t, idxTask.Await(ctx))
			}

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
			if resp.Code != 0 && strings.Contains(resp.Message, "Lance import requires Import V3") {
				gate, err := hp.GetServerConfig("dataCoord.import.enableImportV3")
				if err == nil && (gate == "false" || gate == "auto") {
					t.Skip(resp.Message)
				}
			}
			require.Zero(t, resp.Code, resp.Message)
			progress, err := waitForSnapshotImportState(ctx, baseURL, apiKey, resp.Data.JobID, "Completed", 5*time.Minute)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Equal(t, "Failed", progress.State)
				return
			}
			require.NoError(t, err)
			require.Len(t, progress.Details, tc.wantFiles)
			require.Contains(t, progress.Details[0].FileName, tc.key)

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
			require.Zero(t, count(fmt.Sprintf("id < %d", tc.minID)), "deleted rows must not be imported")
			// Every id is there, also around the border of two import files. With the
			// row count above, no row is stored twice either.
			ids := make(map[int64]struct{}, tc.wantRows)
			for from := tc.minID; from <= lastID; from += 10000 {
				rs, err := mc.Query(ctx, client.NewQueryOption(collName).
					WithFilter(fmt.Sprintf("id >= %d && id < %d", from, from+10000)).WithOutputFields("id").
					WithConsistencyLevel(entity.ClStrong))
				require.NoError(t, err)
				for i := range rs.ResultCount {
					id, err := rs.GetColumn("id").GetAsInt64(i)
					require.NoError(t, err)
					ids[id] = struct{}{}
				}
			}
			distinct := len(ids)
			require.Equal(t, tc.wantRows, distinct, "distinct ids up to %d", lastID)

			// score is null on every 7th id in Lance; the field's default (-1) replaces it.
			// The old format has no null numbers and stores 0.
			nullScore := "score == -1"
			if tc.oldFormat {
				nullScore = "score == 0"
			}
			require.Zero(t, count("score is null"))
			require.EqualValues(t, count("id % 7 == 0"), count(nullScore))
			require.EqualValues(t, count("id % 7 == 0"), count("id % 7 == 0 && "+nullScore), "score is in other rows")
			// tag is null on every 5th id and has no default, so it stays null.
			require.EqualValues(t, count("id % 5 == 0"), count("tag is null"))
			require.EqualValues(t, count("id % 5 == 0"), count("id % 5 == 0 && tag is null"), "tag is in other rows")
			require.EqualValues(t, count("id % 4 == 0"), count("doc is null"))
			require.EqualValues(t, count("id % 4 == 0"), count("id % 4 == 0 && doc is null"), "doc is in other rows")
			// The old format has no null lists and stores empty ones.
			nullLabels := "labels is null"
			if tc.oldFormat {
				nullLabels = "array_length(labels) == 0"
			}
			require.EqualValues(t, count("id % 9 == 0"), count("id % 9 == 0 && "+nullLabels))
			require.EqualValues(t, count("id % 9 != 0 && id % 3 == 2"), count("array_length(labels) == 2"))
			// Fields without a column are filled with null or the default.
			require.EqualValues(t, tc.wantRows, count("note is null"))
			require.EqualValues(t, tc.wantRows, count("level == 3"))
			// $meta is the dynamic field.
			require.EqualValues(t, count("id % 2 == 1"), count("parity == 1"))
			require.EqualValues(t, count("parity == 1"), count("id % 2 == 1 && parity == 1"), "$meta is in other rows")
			// It is null on every 6th id: such a row can be read back.
			rs, err := mc.Query(ctx, client.NewQueryOption(collName).
				WithFilter(fmt.Sprintf("id == %d", tc.minID+6-tc.minID%6)).WithOutputFields("*").
				WithConsistencyLevel(entity.ClStrong))
			require.NoError(t, err, "read a row whose $meta is null")
			require.Equal(t, 1, rs.ResultCount)

			// The values of a row belong together: in the first and last rows, around a border
			// of the chunks milvus-storage reads, and around the middle, where version 3 has the
			// border of its import files.
			mid := tc.minID + tc.wantRows/2
			for _, id := range []int{tc.minID, tc.minID + 1023, tc.minID + 1024, mid - 1, mid, mid + 1, lastID} {
				rs, err := mc.Query(ctx, client.NewQueryOption(collName).
					WithFilter(fmt.Sprintf("id == %d", id)).WithOutputFields("score", "tag", "embedding", "doc", "labels", "sparse").
					WithConsistencyLevel(entity.ClStrong))
				require.NoError(t, err)
				require.Equal(t, 1, rs.ResultCount, "id %d", id)
				if id%7 != 0 {
					score, err := rs.GetColumn("score").GetAsDouble(0)
					require.NoError(t, err)
					require.Equal(t, float64(id)*0.5, score, "score of id %d", id)
				}
				if id%5 != 0 {
					tag, err := rs.GetColumn("tag").GetAsString(0)
					require.NoError(t, err)
					require.Equal(t, fmt.Sprintf("t%d", id%100), tag, "tag of id %d", id)
				}
				vec, err := rs.GetColumn("embedding").Get(0)
				require.NoError(t, err)
				want := make([]float32, lanceImportDim)
				for j := range want {
					want[j] = float32(id + j)
				}
				require.Equal(t, entity.FloatVector(want), vec, "embedding of id %d", id)
				if id%4 != 0 {
					doc, err := rs.GetColumn("doc").Get(0)
					require.NoError(t, err)
					require.JSONEq(t, fmt.Sprintf(`{"n": %d, "s": "d%d"}`, id, id), string(doc.([]byte)), "doc of id %d", id)
				}
				if id%9 != 0 {
					labels, err := rs.GetColumn("labels").Get(0)
					require.NoError(t, err)
					require.ElementsMatch(t, []string{fmt.Sprintf("l%d", id%10), fmt.Sprintf("m%d", id)}[:id%3], labels, "labels of id %d", id)
				}
				sparse, err := rs.GetColumn("sparse").Get(0)
				require.NoError(t, err)
				wantSparse, err := entity.NewSliceSparseEmbedding([]uint32{uint32(id % 1000), uint32(1000 + id)}, []float32{0.5, 1.5})
				require.NoError(t, err)
				require.Equal(t, wantSparse.Serialize(), sparse.(entity.SparseEmbedding).Serialize(), "sparse vector of id %d", id)
			}
		})
	}
}
