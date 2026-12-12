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

// nolint
package milvusclient_test

import (
	"context"
	"fmt"
	"io"
	"log"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	"github.com/milvus-io/milvus/client/v3/milvusclient"
)

func ExampleNew() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cli, err := milvusclient.New(ctx, &milvusclient.ClientConfig{
		Address: milvusAddr,
		APIKey:  "root:Milvus",
		DBName:  "default",
	})
	if err != nil {
		log.Fatalf("connect failed: %v", err)
	}
	defer cli.Close(ctx)
}

func Example_quickstart() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cli, err := milvusclient.New(ctx, &milvusclient.ClientConfig{
		Address: milvusAddr,
	})
	if err != nil {
		log.Fatalf("connect failed: %v", err)
	}
	defer cli.Close(ctx)

	collectionName := "hello_milvus"

	schema := entity.NewSchema().WithDynamicFieldEnabled(true).
		WithField(entity.NewField().
			WithName("id").
			WithDataType(entity.FieldTypeInt64).
			WithIsPrimaryKey(true)).
		WithField(entity.NewField().
			WithName("vector").
			WithDataType(entity.FieldTypeFloatVector).
			WithDim(4)).
		WithField(entity.NewField().
			WithName("text").
			WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(512))

	indexOpt := milvusclient.NewCreateIndexOption(
		collectionName,
		"vector",
		index.NewAutoIndex(entity.COSINE),
	)

	if err := cli.CreateCollection(ctx,
		milvusclient.NewCreateCollectionOption(collectionName, schema).
			WithIndexOptions(indexOpt),
	); err != nil {
		log.Fatalf("create collection failed: %v", err)
	}

	insertRes, err := cli.Insert(ctx,
		milvusclient.NewColumnBasedInsertOption(collectionName).
			WithInt64Column("id", []int64{1, 2, 3}).
			WithFloatVectorColumn("vector", 4, [][]float32{
				{0.1, 0.2, 0.3, 0.4},
				{0.2, 0.3, 0.4, 0.5},
				{0.9, 0.8, 0.7, 0.6},
			}).
			WithVarcharColumn("text", []string{
				"first document",
				"second document",
				"third document",
			}),
	)
	if err != nil {
		log.Fatalf("insert failed: %v", err)
	}
	fmt.Printf("Inserted %d rows\n", insertRes.InsertCount)

	flushTask, err := cli.Flush(ctx, milvusclient.NewFlushOption(collectionName))
	if err != nil {
		log.Fatalf("flush failed: %v", err)
	}
	if err := flushTask.Await(ctx); err != nil {
		log.Fatalf("await flush failed: %v", err)
	}

	loadTask, err := cli.LoadCollection(ctx, milvusclient.NewLoadCollectionOption(collectionName))
	if err != nil {
		log.Fatalf("load collection failed: %v", err)
	}
	if err := loadTask.Await(ctx); err != nil {
		log.Fatalf("await load failed: %v", err)
	}

	queryVec := entity.FloatVector([]float32{0.1, 0.2, 0.3, 0.4})
	resultSets, err := cli.Search(ctx,
		milvusclient.NewSearchOption(collectionName, 2, []entity.Vector{queryVec}).
			WithANNSField("vector").
			WithOutputFields("text"),
	)
	if err != nil {
		log.Fatalf("search failed: %v", err)
	}

	for _, rs := range resultSets {
		fmt.Printf("IDs: %v\n", rs.IDs)
		fmt.Printf("Scores: %v\n", rs.Scores)
		fmt.Printf("Texts: %v\n", rs.GetColumn("text"))
	}
}

func ExampleClient_RefreshExternalCollection() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cli, err := milvusclient.New(ctx, &milvusclient.ClientConfig{
		Address: milvusAddr,
	})
	if err != nil {
		log.Fatalf("connect failed: %v", err)
	}
	defer cli.Close(ctx)

	collectionName := "external_docs"

	schema := entity.NewSchema().
		WithExternalSource("s3://bucket/datasets/docs").
		WithExternalSpec(`{"format":"parquet"}`).
		WithField(entity.NewField().
			WithName("id").
			WithDataType(entity.FieldTypeInt64).
			WithExternalField("doc_id")).
		WithField(entity.NewField().
			WithName("vector").
			WithDataType(entity.FieldTypeFloatVector).
			WithDim(4).
			WithExternalField("embedding"))

	if err := cli.CreateCollection(ctx, milvusclient.NewCreateCollectionOption(collectionName, schema)); err != nil {
		log.Fatalf("create external collection failed: %v", err)
	}

	refreshRes, err := cli.RefreshExternalCollection(ctx,
		milvusclient.NewRefreshExternalCollectionOption(collectionName).
			WithExternalSource("s3://bucket/datasets/docs_v2"),
	)
	if err != nil {
		log.Fatalf("refresh external collection failed: %v", err)
	}

	progress, err := cli.GetRefreshExternalCollectionProgress(ctx,
		milvusclient.NewGetRefreshExternalCollectionProgressOption(refreshRes.JobID),
	)
	if err != nil {
		log.Fatalf("get refresh progress failed: %v", err)
	}
	fmt.Printf("Job %d state=%s progress=%d%%\n", progress.JobID, progress.State, progress.Progress)

	jobs, err := cli.ListRefreshExternalCollectionJobs(ctx,
		milvusclient.NewListRefreshExternalCollectionJobsOption(collectionName),
	)
	if err != nil {
		log.Fatalf("list refresh jobs failed: %v", err)
	}
	fmt.Printf("Total refresh jobs: %d\n", len(jobs))
}

func ExampleClient_CreateSnapshot() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cli, err := milvusclient.New(ctx, &milvusclient.ClientConfig{
		Address: milvusAddr,
	})
	if err != nil {
		log.Fatalf("connect failed: %v", err)
	}
	defer cli.Close(ctx)

	collectionName := "hello_milvus"
	snapshotName := "hello_milvus_snap_v1"

	if err := cli.CreateSnapshot(ctx,
		milvusclient.NewCreateSnapshotOption(snapshotName, collectionName).
			WithDescription("daily backup"),
	); err != nil {
		log.Fatalf("create snapshot failed: %v", err)
	}

	snapshots, err := cli.ListSnapshots(ctx, milvusclient.NewListSnapshotsOption(collectionName))
	if err != nil {
		log.Fatalf("list snapshots failed: %v", err)
	}
	fmt.Printf("Snapshots: %v\n", snapshots)

	restoreJobID, err := cli.RestoreSnapshot(ctx,
		milvusclient.NewRestoreSnapshotOption(snapshotName, collectionName, "hello_milvus_restored"),
	)
	if err != nil {
		log.Fatalf("restore snapshot failed: %v", err)
	}

	state, err := cli.GetRestoreSnapshotState(ctx,
		milvusclient.NewGetRestoreSnapshotStateOption(restoreJobID),
	)
	if err != nil {
		log.Fatalf("get restore state failed: %v", err)
	}
	fmt.Printf("Restore job %d state=%s progress=%d%%\n", state.GetJobId(), state.GetState(), state.GetProgress())

	if err := cli.DropSnapshot(ctx, milvusclient.NewDropSnapshotOption(snapshotName, collectionName)); err != nil {
		log.Fatalf("drop snapshot failed: %v", err)
	}
}

func ExampleClient_CreateRowPolicy() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cli, err := milvusclient.New(ctx, &milvusclient.ClientConfig{
		Address: milvusAddr,
	})
	if err != nil {
		log.Fatalf("connect failed: %v", err)
	}
	defer cli.Close(ctx)

	collectionName := "multi_tenant_docs"

	if err := cli.CreateRowPolicy(ctx,
		milvusclient.NewCreateRowPolicyOption(
			collectionName,
			"tenant_isolation",
			milvuspb.RowPolicyType_RowPolicyTypePermissive,
			milvuspb.RowPolicyAction_Search,
			milvuspb.RowPolicyAction_Query,
		).
			WithUsingExpr("tenant == $current_principal").
			WithDescription("restrict reads to caller's tenant"),
	); err != nil {
		log.Fatalf("create row policy failed: %v", err)
	}

	if err := cli.SetRLSPrincipalTags(ctx,
		milvusclient.NewSetRLSPrincipalTagsOption(collectionName, "alice", `{"department":"engineering"}`),
	); err != nil {
		log.Fatalf("set principal tags failed: %v", err)
	}

	policies, err := cli.ListRowPolicies(ctx, milvusclient.NewListRowPoliciesOption(collectionName))
	if err != nil {
		log.Fatalf("list row policies failed: %v", err)
	}
	fmt.Printf("Configured %d row policies\n", len(policies))

	if err := cli.DropRowPolicy(ctx, milvusclient.NewDropRowPolicyOption(collectionName, "tenant_isolation")); err != nil {
		log.Fatalf("drop row policy failed: %v", err)
	}
}

func ExampleClient_Search_bm25() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cli, err := milvusclient.New(ctx, &milvusclient.ClientConfig{
		Address: milvusAddr,
	})
	if err != nil {
		log.Fatalf("connect failed: %v", err)
	}
	defer cli.Close(ctx)

	collectionName := "bm25_articles"

	schema := entity.NewSchema().
		WithField(entity.NewField().
			WithName("id").
			WithDataType(entity.FieldTypeInt64).
			WithIsPrimaryKey(true).
			WithIsAutoID(true)).
		WithField(entity.NewField().
			WithName("content").
			WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(2048).
			WithEnableAnalyzer(true)).
		WithField(entity.NewField().
			WithName("sparse_vector").
			WithDataType(entity.FieldTypeSparseVector)).
		WithFunction(entity.NewFunction().
			WithName("content_bm25").
			WithType(entity.FunctionTypeBM25).
			WithInputFields("content").
			WithOutputFields("sparse_vector"))

	idxOpt := milvusclient.NewCreateIndexOption(
		collectionName,
		"sparse_vector",
		index.NewSparseInvertedIndex(entity.BM25, 0.2),
	)

	if err := cli.CreateCollection(ctx,
		milvusclient.NewCreateCollectionOption(collectionName, schema).
			WithIndexOptions(idxOpt),
	); err != nil {
		log.Fatalf("create collection failed: %v", err)
	}

	if _, err := cli.Insert(ctx,
		milvusclient.NewColumnBasedInsertOption(collectionName).
			WithVarcharColumn("content", []string{
				"Milvus is a distributed vector database.",
				"BM25 full-text search pairs naturally with dense embeddings.",
			}),
	); err != nil {
		log.Fatalf("insert failed: %v", err)
	}

	loadTask, err := cli.LoadCollection(ctx, milvusclient.NewLoadCollectionOption(collectionName))
	if err != nil {
		log.Fatalf("load collection failed: %v", err)
	}
	if err := loadTask.Await(ctx); err != nil {
		log.Fatalf("await load failed: %v", err)
	}

	resultSets, err := cli.Search(ctx,
		milvusclient.NewSearchOption(collectionName, 5, []entity.Vector{entity.Text("vector database")}).
			WithANNSField("sparse_vector").
			WithOutputFields("content"),
	)
	if err != nil {
		log.Fatalf("BM25 search failed: %v", err)
	}

	for _, rs := range resultSets {
		fmt.Printf("Matched %d documents\n", rs.ResultCount)
	}
}

func ExampleClient_Grep() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cli, err := milvusclient.New(ctx, &milvusclient.ClientConfig{
		Address: milvusAddr,
	})
	if err != nil {
		log.Fatalf("connect failed: %v", err)
	}
	defer cli.Close(ctx)

	rs, err := cli.Grep(ctx,
		milvusclient.NewGrepOption("bm25_articles", "content", "vector").
			WithLimit(10).
			WithOutputFields("id", "content", "matches"),
	)
	if err != nil {
		log.Fatalf("grep failed: %v", err)
	}
	fmt.Printf("Matched %d rows\n", rs.ResultCount)
}

func ExampleClient_SearchIterator() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cli, err := milvusclient.New(ctx, &milvusclient.ClientConfig{
		Address: milvusAddr,
	})
	if err != nil {
		log.Fatalf("connect failed: %v", err)
	}
	defer cli.Close(ctx)

	queryVec := entity.FloatVector([]float32{0.1, 0.2, 0.3, 0.4})
	iter, err := cli.SearchIterator(ctx,
		milvusclient.NewSearchIteratorOption("hello_milvus", queryVec).
			WithANNSField("vector").
			WithBatchSize(100).
			WithIteratorLimit(500).
			WithOutputFields("text"),
	)
	if err != nil {
		log.Fatalf("create search iterator failed: %v", err)
	}

	for {
		rs, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			log.Fatalf("iterate search results failed: %v", err)
		}
		fmt.Printf("Batch size: %d\n", rs.ResultCount)
	}
}

func ExampleClient_QueryIterator() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cli, err := milvusclient.New(ctx, &milvusclient.ClientConfig{
		Address: milvusAddr,
	})
	if err != nil {
		log.Fatalf("connect failed: %v", err)
	}
	defer cli.Close(ctx)

	iter, err := cli.QueryIterator(ctx,
		milvusclient.NewQueryIteratorOption("hello_milvus").
			WithFilter("id > 0").
			WithBatchSize(100).
			WithIteratorLimit(500).
			WithOutputFields("id", "text"),
	)
	if err != nil {
		log.Fatalf("create query iterator failed: %v", err)
	}

	for {
		rs, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			log.Fatalf("iterate query results failed: %v", err)
		}
		fmt.Printf("Batch size: %d\n", rs.ResultCount)
	}
}
