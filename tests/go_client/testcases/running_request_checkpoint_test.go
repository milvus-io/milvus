//go:build running_requests_l3

package testcases

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

type runningRequestCheckpointPod struct {
	namespace string
	name      string
}

func (pod runningRequestCheckpointPod) run(ctx context.Context, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	prefix := []string{"-n", pod.namespace, "exec", pod.name, "-c", "proxy", "--"}
	output, err := exec.CommandContext(ctx, "kubectl", append(prefix, args...)...).CombinedOutput()
	return strings.TrimSpace(string(output)), err
}

func TestGoCancelAndRepeatWhileRequestExitIsHeld(t *testing.T) {
	pod := runningRequestCheckpointPod{
		namespace: os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_NAMESPACE"),
		name:      os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_PROXY_POD"),
	}
	uri := os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_PROXY_URI")
	if uri == "" && pod.namespace == "" && pod.name == "" {
		t.Skip("requires the checkpoint Proxy Pod, namespace and direct URI")
	}
	require.NotEmpty(t, uri)
	require.NotEmpty(t, pod.namespace)
	require.NotEmpty(t, pod.name)

	for _, state := range []string{"Queued", "Running"} {
		t.Run(state, func(t *testing.T) {
			ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
			config := hp.GetDefaultClientConfig()
			config.Address = uri
			app := hp.CreateMilvusClient(ctx, t, config)
			suffix := strings.ReplaceAll(uuid.NewString(), "-", "")
			collection := "running_requests_l1_" + suffix
			prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, app, hp.NewCreateCollectionParams(hp.Int64Vec),
				hp.TNewFieldsOption(), hp.TNewSchemaOption().TWithName(collection))
			require.Equal(t, collection, schema.CollectionName)
			prepare.InsertData(ctx, t, app, hp.NewInsertParams(schema), hp.TNewDataOption().TWithNb(100000))
			prepare.FlushData(ctx, t, app, collection)
			field := common.DefaultFloatVecFieldName
			prepare.CreateIndex(ctx, t, app, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{
				field: index.NewFlatIndex(entity.L2),
			}))
			prepare.Load(ctx, t, app, hp.NewLoadParams(collection))

			gatePrefix := "/tmp/milvus-rr-t04-"
			if state == "Queued" {
				gatePrefix += "queued-"
			}
			gate := gatePrefix + collection
			reason := "go-checkpoint-" + suffix
			vectors := hp.GenSearchVectors(16384, common.DefaultDim, entity.FieldTypeFloatVector)
			output, err := pod.run(ctx, "touch", gate+".armed")
			require.NoError(t, err, output)
			t.Cleanup(func() {
				output, err := pod.run(context.Background(), "rm", "-f", gate+".armed")
				require.NoError(t, err, output)
			})

			callCtx, stop := context.WithCancel(ctx)
			defer stop()
			finished := make(chan error, 1)
			go func() {
				if state == "Queued" {
					_, err := app.Query(callCtx, client.NewQueryOption(collection).
						WithFilter(fmt.Sprintf("%s == 0", common.DefaultInt64FieldName)))
					finished <- err
					return
				}
				_, err := app.Search(callCtx, client.NewSearchOption(collection, 10, vectors).
					WithANNSField(field).WithConsistencyLevel(entity.ClStrong))
				finished <- err
			}()

			var requestID string
			for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
				output, err := pod.run(ctx, "cat", gate+".reached")
				if err == nil && output != "" {
					requestID = output
					break
				}
				select {
				case err := <-finished:
					t.Fatalf("request ended before the %s checkpoint: %v", state, err)
				default:
				}
				time.Sleep(100 * time.Millisecond)
			}
			require.Regexp(t, `^\d+-[0-9a-z]+-[0-9a-z]+$`, requestID, "checkpoint did not publish a request ID")
			list := func() []*entity.RunningRequest {
				result, err := app.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(collection))
				require.NoError(t, err)
				require.NotEmpty(t, result.NodeResults)
				for _, node := range result.NodeResults {
					require.NoError(t, node.Err)
					require.False(t, node.Unimplemented)
				}
				return result.Requests
			}
			held := list()
			require.Len(t, held, 1)
			require.Equal(t, requestID, held[0].ID)
			require.Equal(t, state, held[0].State)
			if state == "Queued" {
				require.Zero(t, held[0].Queued)
				require.Empty(t, held[0].TaskIDs)
			}

			cancel := func() *client.CancelRequestsResult {
				result, err := app.CancelRequests(ctx, client.NewCancelRequestsOption(requestID).WithReason(reason))
				require.NoError(t, err)
				require.NotEmpty(t, result.NodeResults)
				for _, node := range result.NodeResults {
					require.NoError(t, node.Err)
					require.False(t, node.Unimplemented)
				}
				require.Empty(t, result.Undetermined)
				return result
			}
			for _, expected := range []string{state, "Canceling"} {
				result := cancel()
				require.Len(t, result.Canceled, 1)
				require.Equal(t, requestID, result.Canceled[0].ID)
				require.Equal(t, expected, result.Canceled[0].State)
				require.Empty(t, result.NotFound)
				rows := list()
				require.Len(t, rows, 1)
				require.Equal(t, requestID, rows[0].ID)
				require.Equal(t, "Canceling", rows[0].State)
			}
			output, err = pod.run(ctx, "rm", "-f", gate+".armed")
			require.NoError(t, err, output)
			select {
			case err := <-finished:
				var coded interface{ Code() int32 }
				require.ErrorContains(t, err, reason)
				require.True(t, errors.As(err, &coded), "request error has no server code: %v", err)
				require.EqualValues(t, 3002, coded.Code())
			case <-time.After(60 * time.Second):
				t.Fatalf("%s request did not return after the checkpoint was released", state)
			}
			require.Empty(t, list())
			exited := cancel()
			require.Empty(t, exited.Canceled)
			require.Equal(t, []string{requestID}, exited.NotFound)
		})
	}
}
