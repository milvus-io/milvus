//go:build running_requests_l3

package testcases

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

type runningRequestTaskEvent struct {
	RequestID string  `json:"request_id"`
	TaskID    int64   `json:"task_id"`
	TaskIDs   []int64 `json:"task_ids"`
	Canceled  bool    `json:"canceled"`
}

func TestGoCancelAcrossRunningRequestInternalTasks(t *testing.T) {
	runRunningRequestCheckpointTransports(t, checkGoCancelAcrossRunningRequestInternalTasks)
}

func checkGoCancelAcrossRunningRequestInternalTasks(t *testing.T, rest *runningSearchREST) {
	pod := runningRequestCheckpointPod{
		namespace: os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_NAMESPACE"),
		name:      os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_PROXY_POD"),
	}
	uri := os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_PROXY_URI")
	if pod.namespace == "" && pod.name == "" && uri == "" {
		t.Skip("requires the T12 checkpoint Proxy Pod, namespace and direct URI")
	}
	require.NotEmpty(t, pod.namespace)
	require.NotEmpty(t, pod.name)
	require.NotEmpty(t, uri)

	for _, path := range []string{"requery", "search_by_id", "retry"} {
		t.Run(path, func(t *testing.T) {
			ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
			cfg := hp.GetDefaultClientConfig()
			cfg.Address = uri
			app := hp.CreateMilvusClient(ctx, t, cfg)
			collection := "running_requests_l1_" + strings.ReplaceAll(uuid.NewString(), "-", "")
			prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, app, hp.NewCreateCollectionParams(hp.Int64Vec),
				hp.TNewFieldsOption(), hp.TNewSchemaOption().TWithName(collection))
			require.Equal(t, collection, schema.CollectionName)
			prepare.InsertData(ctx, t, app, hp.NewInsertParams(schema), hp.TNewDataOption().TWithNb(3000))
			prepare.FlushData(ctx, t, app, collection)
			field := common.DefaultFloatVecFieldName
			prepare.CreateIndex(ctx, t, app, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{
				field: index.NewFlatIndex(entity.L2),
			}))
			prepare.Load(ctx, t, app, hp.NewLoadParams(collection))

			controlPrepare, controlSchema := hp.CollPrepare.CreateCollection(ctx, t, app, hp.NewCreateCollectionParams(hp.Int64Vec),
				hp.TNewFieldsOption(), hp.TNewSchemaOption())
			controlName := controlSchema.CollectionName
			controlPrepare.InsertData(ctx, t, app, hp.NewInsertParams(controlSchema), hp.TNewDataOption().TWithNb(3000))
			controlPrepare.FlushData(ctx, t, app, controlName)
			controlPrepare.CreateIndex(ctx, t, app, hp.TNewIndexParams(controlSchema).TWithFieldIndex(map[string]index.Index{
				field: index.NewFlatIndex(entity.L2),
			}))
			controlPrepare.Load(ctx, t, app, hp.NewLoadParams(controlName))
			controlVectors := hp.GenSearchVectors(2, common.DefaultDim, entity.FieldTypeFloatVector)
			baseline, err := app.Search(ctx, client.NewSearchOption(controlName, 10, controlVectors).WithANNSField(field))
			require.NoError(t, err)
			type controlOutcome struct {
				results []client.ResultSet
				err     error
			}
			controlDone := make(chan controlOutcome, 1)
			gate := "/tmp/milvus-rr-t12-" + path + "-" + collection
			run := func(args ...string) {
				output, err := pod.run(ctx, args...)
				require.NoError(t, err, output)
			}
			run("touch", gate+".armed")
			t.Cleanup(func() {
				output, err := pod.run(context.Background(), "rm", "-f", gate+".armed", gate+".advance",
					gate+".before", gate+".during", gate+".exit", gate+".retry", gate+".unexpected")
				require.NoError(t, err, output)
			})

			trace := client.NewClientRequestID()
			vectors := hp.GenSearchVectors(2, common.DefaultDim, entity.FieldTypeFloatVector)
			callCtx, stop := context.WithCancel(client.WithClientRequestID(ctx, trace))
			defer stop()
			finished := make(chan error, 1)
			go func() {
				opt := client.NewSearchOption(collection, 10, vectors)
				switch path {
				case "search_by_id":
					opt = client.NewSearchByIDsOption(collection, 10,
						column.NewColumnInt64(common.DefaultInt64FieldName, []int64{0, 1}))
				case "requery":
					opt.WithOutputFields(field)
				}
				_, err := app.Search(callCtx, opt.WithANNSField(field))
				finished <- err
			}()

			readEvent := func(phase string) runningRequestTaskEvent {
				deadline := time.Now().Add(30 * time.Second)
				for time.Now().Before(deadline) {
					raw, err := pod.run(ctx, "cat", gate+"."+phase)
					if err == nil && raw != "" {
						var event runningRequestTaskEvent
						require.NoError(t, json.Unmarshal([]byte(raw), &event))
						return event
					}
					time.Sleep(100 * time.Millisecond)
				}
				t.Fatalf("checkpoint did not publish %s for %s", phase, path)
				return runningRequestTaskEvent{}
			}
			checkSnapshot := func(event runningRequestTaskEvent) {
				rows := rest.list(t, ctx, app.Client, collection)
				require.Len(t, rows, 1)
				row := rows[0]
				require.Equal(t, event.RequestID, row.ID)
				require.Equal(t, trace, row.TraceID)
				require.Contains(t, event.TaskIDs, event.TaskID)
				require.ElementsMatch(t, event.TaskIDs, row.TaskIDs)
			}

			go func() {
				results, err := app.Search(ctx, client.NewSearchOption(controlName, 10, controlVectors).WithANNSField(field))
				controlDone <- controlOutcome{results, err}
			}()
			before := readEvent("before")
			require.NotEmpty(t, before.RequestID)
			checkSnapshot(before)
			run("touch", gate+".advance")
			during := readEvent("during")
			require.Equal(t, before.RequestID, during.RequestID)
			checkSnapshot(during)
			if path == "retry" {
				first := readEvent("retry")
				require.Equal(t, during.RequestID, first.RequestID)
				require.NotEqual(t, during.TaskID, first.TaskID)
			}

			reason := "go checkpoint task cancellation"
			rest.cancel(t, ctx, app.Client, during.RequestID, reason)
			run("rm", "-f", gate+".armed")
			select {
			case err := <-finished:
				var coded interface{ Code() int32 }
				require.ErrorContains(t, err, reason)
				require.True(t, errors.As(err, &coded))
				require.EqualValues(t, 3002, coded.Code())
			case <-time.After(60 * time.Second):
				t.Fatal("Search did not finish after checkpoint cancellation")
			}
			exit := readEvent("exit")
			require.Equal(t, during.RequestID, exit.RequestID)
			require.Equal(t, during.TaskID, exit.TaskID)
			require.True(t, exit.Canceled)
			run("test", "!", "-e", gate+".unexpected")
			require.Empty(t, rest.list(t, ctx, app.Client, collection))
			select {
			case outcome := <-controlDone:
				require.NoError(t, outcome.err)
				require.Len(t, outcome.results, len(baseline))
				for i, group := range outcome.results {
					require.Equal(t, baseline[i].IDs, group.IDs)
					require.InDeltaSlice(t, baseline[i].Scores, group.Scores, 1e-5)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.Empty(t, rest.list(t, ctx, app.Client, controlName))
		})
	}
}
