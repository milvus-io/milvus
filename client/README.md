# Go MilvusClient

[![license](https://img.shields.io/hexpm/l/plug.svg?color=green)](https://github.com/milvus-io/milvus/blob/master/LICENSE)
[![Go Reference](https://pkg.go.dev/badge/github.com/milvus-io/milvus/client/v3.svg)](https://pkg.go.dev/github.com/milvus-io/milvus/client/v3)

Official Go SDK (`github.com/milvus-io/milvus/client/v3`) for [Milvus](https://github.com/milvus-io/milvus). To contribute to this project, please read the [contribution guidelines](https://github.com/milvus-io/milvus/blob/master/CONTRIBUTING.md) first.

## Prerequisites

- Go 1.25.0 or higher (see [`go.mod`](go.mod))
- A running Milvus instance (default gRPC endpoint: `localhost:19530`)

## Installation

Install the Milvus Go SDK v3 module:

```shell
go get github.com/milvus-io/milvus/client/v3
```

Import the `milvusclient` package (and supporting packages such as `entity` and `index` as needed):

```go
import (
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	"github.com/milvus-io/milvus/client/v3/milvusclient"
)
```

## Quickstart

The example below connects to Milvus, creates a collection with a schema and index, inserts entities, flushes and loads the collection, runs a vector similarity search, and closes the client:

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	"github.com/milvus-io/milvus/client/v3/milvusclient"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Connect to Milvus.
	cli, err := milvusclient.New(ctx, &milvusclient.ClientConfig{
		Address: "localhost:19530",
	})
	if err != nil {
		log.Fatalf("connect failed: %v", err)
	}
	defer cli.Close(ctx)

	collectionName := "hello_milvus"

	// 2. Define schema and create a collection with an AUTOINDEX.
	//    For rapid prototyping with a default (id, vector) schema that is
	//    automatically indexed and loaded, use:
	//      milvusclient.SimpleCreateCollectionOptions(collectionName, 4)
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

	// 3. Insert column-based data.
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

	// 4. Flush inserted data and load the collection into memory.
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

	// 5. Perform a vector similarity search.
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
```

> **Tip:** For Zilliz Cloud or authenticated clusters, pass `APIKey` (or `Username` and `Password`) in `ClientConfig`. Using an `https://` URL in `Address` automatically enables TLS.

## Packages

| Package | Purpose |
| --- | --- |
| [`milvusclient`](milvusclient/) | Main gRPC client (`Client`, `ClientConfig`, option builders, iterators, snapshots, RLS, external collections, telemetry) |
| [`entity`](entity/) | Domain models for schemas, fields, vectors, functions (BM25 / rerank), collections, databases, and RBAC |
| [`column`](column/) | Typed column builders and readers for column-based `Insert`, `Upsert`, `Search`, and `Query` results |
| [`index`](index/) | Vector and scalar index definitions (`NewAutoIndex`, `NewHNSWIndex`, `NewSparseInvertedIndex`, `NewInvertedIndex`, etc.) |
| [`row`](row/) | Struct-to-row encoding/decoding helpers for row-based `Insert` and `Upsert` |
| [`functionchain`](functionchain/) | Composable server-side function chains (including `QueryScan` grep and search pipelines) |
| [`bulkwriter`](bulkwriter/) | Offline bulk-import file writers |

## Migration Guide

### From `github.com/milvus-io/milvus-sdk-go/v2` to `client/v2` / `client/v3`

The standalone `milvus-sdk-go/v2` repository was superseded by the in-repo `github.com/milvus-io/milvus/client` module (`milvusclient` package). Key API differences:

| Area | Legacy `milvus-sdk-go/v2` | `milvus/client/v2` & `client/v3` |
| --- | --- | --- |
| Import path | `github.com/milvus-io/milvus-sdk-go/v2/client` | `github.com/milvus-io/milvus/client/v3/milvusclient` |
| Client constructor | `client.NewClient(ctx, client.Config{...})` (returns `client.Client` interface) | `milvusclient.New(ctx, &milvusclient.ClientConfig{...})` (returns `*milvusclient.Client`) |
| Closing the client | `cli.Close()` | `cli.Close(ctx)` |
| Method parameters | Positional arguments (e.g. `Search(ctx, coll, parts, expr, fields, vecs, ...)`) | Option builders (`NewSearchOption(...)`, `NewColumnBasedInsertOption(...)`, etc.) + variadic `...grpc.CallOption` |
| Async operations | Synchronous or `async bool` flag | Returns task handle (`*CreateIndexTask`, `LoadTask`, `*FlushTask`) with `.Await(ctx)` |
| Quick collection setup | Manual `CreateCollection` + `CreateIndex` + `LoadCollection` | `SimpleCreateCollectionOptions(name, dim)` creates schema, index, and loads in one call |

Before (`milvus-sdk-go/v2`):

```go
cli, err := client.NewClient(ctx, client.Config{Address: "localhost:19530"})
defer cli.Close()

results, err := cli.Search(ctx, "hello_milvus", nil, "", []string{"text"},
	[]entity.Vector{entity.FloatVector(vec)}, "vector", entity.COSINE, 5, sp)
```

After (`milvus/client/v3`):

```go
cli, err := milvusclient.New(ctx, &milvusclient.ClientConfig{Address: "localhost:19530"})
defer cli.Close(ctx)

results, err := cli.Search(ctx,
	milvusclient.NewSearchOption("hello_milvus", 5, []entity.Vector{entity.FloatVector(vec)}).
		WithANNSField("vector").
		WithOutputFields("text"),
)
```

### From `github.com/milvus-io/milvus/client/v2` to `github.com/milvus-io/milvus/client/v3`

`client/v3` preserves the `milvusclient` option-builder API from `client/v2` while targeting Milvus 3.0 (`SDKVersion = "3.0.0"`):

1. **Upgrade Go toolchain**: Ensure Go `1.25.0` or later is installed.
2. **Update module imports**: Replace `github.com/milvus-io/milvus/client/v2` with `github.com/milvus-io/milvus/client/v3` in `go.mod` and `.go` files.
3. **Update proto imports (if used directly)**: Replace `github.com/milvus-io/milvus-proto/go-api/v2` with `github.com/milvus-io/milvus-proto/go-api/v3` (for example, when using RLS policy types, snapshot responses, or replication RPCs).
4. **Explore v3 capabilities**:
   - **External Collections**: `entity.Schema.WithExternalSource`, `RefreshExternalCollection`, `GetRefreshExternalCollectionProgress`, `ListRefreshExternalCollectionJobs`
   - **Collection Snapshots**: `CreateSnapshot`, `ListSnapshots`, `DescribeSnapshot`, `RestoreSnapshot`, `ExportSnapshot`, `RestoreExternalSnapshot`, `PinSnapshotData`
   - **Row-Level Security (RLS)**: `CreateRowPolicy`, `UpdateRowPolicy`, `DropRowPolicy`, `ListRowPolicies`, `SetRLSPrincipalTags`
   - **Function Chains & Grep**: `functionchain.NewFunctionChain`, `NewGrepOption`, `(*Client).Grep`
   - **Search & Query Iterators**: `SearchIterator`, `QueryIterator`
   - **Client Telemetry**: `ClientConfig.TelemetryConfig`, `(*Client).GetTelemetry`

## API Documentation & Examples

- Go package reference: [pkg.go.dev/github.com/milvus-io/milvus/client/v3](https://pkg.go.dev/github.com/milvus-io/milvus/client/v3)
- Milvus Go SDK documentation: [https://milvus.io/api-reference/go/v3.0.x/About.md](https://milvus.io/api-reference/go/v3.0.x/About.md)
- Runnable Go examples: see [`milvusclient/*_example_test.go`](milvusclient/) and [`milvusclient/example_test.go`](milvusclient/example_test.go)

## Code Format

The Go source code is formatted using `gci` and `gofumpt`. Please run `make lint-fix` before submitting a PR.
