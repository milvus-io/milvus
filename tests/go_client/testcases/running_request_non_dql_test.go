//go:build running_requests_l3

package testcases

import (
	"context"
	"os"
	"os/exec"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

const runningRequestAccessTimeLayout = "2006/01/02 15:04:05.999999999 -0700"

var runningRequestAccessSpan = regexp.MustCompile(
	`\[T02-RPC\] \[([0-9a-f]{32})\] \[(Insert|CreateIndex|ListRunningRequests)\] \[([^\]]+)\] \[([^\]]+)\]`,
)

func TestGoListExcludesInFlightNonDQL(t *testing.T) {
	if os.Getenv("MILVUS_RUNNING_REQUEST_ACCESS_LOG") != "1" {
		t.Skip("requires the T02-correlated Proxy access-log format")
	}
	namespace := os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_NAMESPACE")
	pod := os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_PROXY_POD")
	uri := os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_PROXY_URI")
	require.NotEmpty(t, namespace)
	require.NotEmpty(t, pod)
	require.NotEmpty(t, uri)

	for _, method := range []string{"Insert", "CreateIndex"} {
		t.Run(method, func(t *testing.T) {
			ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
			config := hp.GetDefaultClientConfig()
			config.Address = uri
			writer := hp.CreateMilvusClient(ctx, t, config)
			reader := hp.CreateMilvusClient(ctx, t, config)

			attempts, workers := 4, 1
			if method == "CreateIndex" {
				attempts, workers = 12, 4
			}
			for i := 0; i < attempts; i++ {
				_, schema := hp.CollPrepare.CreateCollection(ctx, t, writer, hp.NewCreateCollectionParams(hp.Int64Vec),
					hp.TNewFieldsOption(), hp.TNewSchemaOption())
				collection := schema.CollectionName
				trace := client.NewClientRequestID()
				call := func() error {
					ctx := client.WithClientRequestID(ctx, trace)
					if method == "CreateIndex" {
						// Only the server RPC counts, not index-build polling.
						_, err := writer.CreateIndex(ctx, client.NewCreateIndexOption(collection,
							common.DefaultFloatVecFieldName, index.NewFlatIndex(entity.L2)))
						return err
					}

					const rows = 32768
					id := make([]int64, rows)
					vectors := make([][]float32, rows)
					vector := common.GenFloatVector(common.DefaultDim)
					for i := range id {
						id[i], vectors[i] = int64(i), vector
					}
					result, err := writer.Insert(ctx, client.NewColumnBasedInsertOption(collection).
						WithInt64Column(common.DefaultInt64FieldName, id).
						WithFloatVectorColumn(common.DefaultFloatVecFieldName, common.DefaultDim, vectors))
					if err == nil {
						require.EqualValues(t, rows, result.InsertCount)
					}
					return err
				}
				snapshots := sampleGoListDuringRPC(t, ctx, reader.Client, collection, workers, call)
				if verifyGoNonDQLOverlap(t, ctx, namespace, pod, method, trace, snapshots) {
					return
				}
			}
			t.Fatalf("No List RPC was fully contained within a server %s RPC", method)
		})
	}
}

func sampleGoListDuringRPC(t *testing.T, ctx context.Context, reader *client.Client, collection string, workers int, call func() error) map[string]int {
	t.Helper()
	type samples struct {
		countByTrace map[string]int
		err          error
	}
	ch := make(chan samples, workers)
	start, stop := make(chan struct{}), make(chan struct{})
	for range workers {
		go func() {
			batch := samples{countByTrace: make(map[string]int)}
			defer func() { ch <- batch }()
			<-start
			for {
				select {
				case <-stop:
					return
				default:
				}
				trace := client.NewClientRequestID()
				response, err := reader.ListRunningRequests(client.WithClientRequestID(ctx, trace),
					client.NewListRunningRequestsOption().WithCollectionName(collection))
				if err != nil {
					batch.err = err
					return
				}
				if len(response.NodeResults) == 0 {
					batch.err = errIncompleteRunningRequestList{}
					return
				}
				for _, node := range response.NodeResults {
					if node.Err != nil || node.Unimplemented {
						batch.err = errIncompleteRunningRequestList{}
						return
					}
				}
				batch.countByTrace[trace] = len(response.Requests)
			}
		}()
	}
	close(start)
	err := func() error {
		defer close(stop)
		return call()
	}()
	collected := make(map[string]int)
	for range workers {
		batch := <-ch
		require.NoError(t, batch.err)
		for trace, count := range batch.countByTrace {
			collected[trace] = count
		}
	}
	require.NoError(t, err)
	return collected
}

type errIncompleteRunningRequestList struct{}

func (errIncompleteRunningRequestList) Error() string {
	return "expected List to receive all Proxy responses"
}

func verifyGoNonDQLOverlap(t *testing.T, ctx context.Context, namespace, pod, method, trace string, snapshots map[string]int) bool {
	t.Helper()
	type span struct{ start, end time.Time }
	type key struct{ trace, method string }
	target := key{trace, method}
	expected := map[key]bool{target: true}
	for id := range snapshots {
		expected[key{id, "ListRunningRequests"}] = true
	}

	var spans map[key]span
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); {
		logCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		logs, err := exec.CommandContext(logCtx, "kubectl", "-n", namespace, "logs", pod,
			"-c", "proxy", "--tail=10000").Output()
		cancel()
		require.NoError(t, err, "read correlated Proxy access logs")
		spans = make(map[key]span)
		for _, fields := range runningRequestAccessSpan.FindAllStringSubmatch(string(logs), -1) {
			id := key{fields[1], fields[2]}
			if !expected[id] {
				continue
			}
			require.NotContains(t, spans, id, "duplicate server trace")
			start, err := time.Parse(runningRequestAccessTimeLayout, fields[3])
			require.NoError(t, err)
			end, err := time.Parse(runningRequestAccessTimeLayout, fields[4])
			require.NoError(t, err)
			spans[id] = span{start, end}
		}
		if len(spans) == len(expected) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}

	require.Len(t, spans, len(expected), "missing correlated Proxy access logs")
	operation := spans[target]
	found := false
	for id, count := range snapshots {
		list := spans[key{id, "ListRunningRequests"}]
		if operation.start.Before(list.start) && !list.start.After(list.end) && list.end.Before(operation.end) {
			require.Zero(t, count, "%s appeared in List during its server RPC", method)
			found = true
		}
	}
	return found
}
