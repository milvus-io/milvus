//go:build running_requests_l3

package testcases

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/entity"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

type runningSearchExitEvent struct {
	Trace             string  `json:"trace_id"`
	Task              string  `json:"task_id"`
	Node              int64   `json:"node_id"`
	Clock             string  `json:"clock_id"`
	Stage             string  `json:"stage"`
	Started           float64 `json:"started_at"`
	CancelArrived     float64 `json:"cancel_arrived_at"`
	Exited            float64 `json:"exited_at"`
	Canceled          bool    `json:"canceled"`
	CompletedNormally bool    `json:"completed_normally"`
	Exclusive         bool    `json:"exclusive_execution"`
	WaitEndedByCancel bool    `json:"wait_ended_by_cancel"`
}

func TestGoCancelLongSearchWorkerExit(t *testing.T) {
	for _, transport := range []string{"go", "rest"} {
		t.Run(transport, func(t *testing.T) { checkGoCancelLongSearchWorkerExit(t, transport) })
	}
}

func checkGoCancelLongSearchWorkerExit(t *testing.T, transport string) {
	var rest *runningSearchREST
	if transport == "rest" {
		uri := strings.TrimRight(os.Getenv("MILVUS_RUNNING_REQUEST_T14_REST_URI"), "/")
		if uri == "" {
			t.Skip("requires the T14 REST management endpoint")
		}
		rest = &runningSearchREST{uri: uri, token: os.Getenv("MILVUS_RUNNING_REQUEST_T14_REST_TOKEN")}
	}
	worker := newRunningRequestEvidencePod(t, "T14_WORKER", "querynode")
	for _, stage := range []string{"waiting", "computing", "compute_log"} {
		t.Run(stage, func(t *testing.T) {
			ctx, stop := context.WithTimeout(context.Background(), 4*time.Minute)
			defer stop()
			app, operator, collection := setupRunningRequestSpecialty(t, ctx, true)
			vectors := hp.GenSearchVectors(16384, common.DefaultDim, entity.FieldTypeFloatVector)
			search := func(ctx context.Context, nq int) ([]client.ResultSet, error) {
				return app.Search(ctx, client.NewSearchOption(collection.Name, 10, vectors[:nq]).
					WithANNSField(common.DefaultFloatVecFieldName).WithConsistencyLevel(entity.ClEventually))
			}
			baseline, err := search(ctx, 1)
			require.NoError(t, err)
			require.Len(t, baseline, 1)

			const root = "/tmp/milvus-rr19"
			config := fmt.Sprintf(`{"collection_id":%d,"expires":%d,"stage":%q,"nq":%d}`,
				collection.ID, time.Now().Add(2*time.Minute).Unix(), stage, len(vectors))
			worker.mustRun(t, ctx, "mkdir", "-p", root)
			worker.mustRun(t, ctx, "sh", "-c", `cd "$1" && set -C && umask 077 &&
				test ! -e t14-start.jsonl && test ! -e t14-exit.jsonl && test ! -e t14.release &&
				printf '%s\n' "$2" > t14.json`, "sh", root, config)
			t.Cleanup(func() {
				worker.mustRun(t, context.Background(), "rm", "-f", root+"/t14.json",
					root+"/t14-start.jsonl", root+"/t14-exit.jsonl", root+"/t14.release")
			})

			traceID := client.NewClientRequestID()
			done := make(chan error, 1)
			go func() {
				_, err := search(client.WithClientRequestID(ctx, traceID), len(vectors))
				done <- err
			}()

			events := func(path string) []runningSearchExitEvent {
				var matching []runningSearchExitEvent
				for _, line := range strings.Split(worker.read(ctx, t, root+"/"+path+".jsonl"), "\n") {
					if line == "" {
						continue
					}
					var event runningSearchExitEvent
					require.NoError(t, json.Unmarshal([]byte(line), &event), line)
					if event.Trace == traceID {
						matching = append(matching, event)
					}
				}
				return matching
			}
			list := func() []*entity.RunningRequest {
				return rest.list(t, ctx, operator, collection.Name)
			}
			var requestID string
			for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
				rows := list()
				if len(rows) > 0 {
					require.Len(t, rows, 1)
					require.Equal(t, traceID, rows[0].TraceID)
					require.Equal(t, "Search", rows[0].Type)
					require.True(t, rows[0].Cancellable)
					requestID = rows[0].ID
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			require.NotEmpty(t, requestID)

			waitEvent := func(path string) runningSearchExitEvent {
				for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); {
					if rows := events(path); len(rows) > 0 {
						require.Len(t, rows, 1)
						return rows[0]
					}
					time.Sleep(100 * time.Millisecond)
				}
				t.Fatalf("missing %s event for trace %s", path, traceID)
				return runningSearchExitEvent{}
			}
			start := waitEvent("t14-start")
			require.Equal(t, stage, start.Stage)
			require.NotEmpty(t, start.Task)
			nativePrefix := root + "/native-" + start.Task
			if stage == "compute_log" {
				require.Eventually(t, func() bool {
					_, err := worker.run(ctx, "test", "-s", nativePrefix+".entered.json")
					return err == nil
				}, 20*time.Second, 100*time.Millisecond)
				t.Cleanup(func() {
					worker.mustRun(t, context.Background(), "rm", "-f", nativePrefix+".entered.json",
						nativePrefix+".canceled.json", nativePrefix+".released.json", nativePrefix+".release")
				})
				var checkpoint struct {
					Trace     string `json:"trace_id"`
					Position  string `json:"position"`
					Completed int    `json:"completed_queries"`
					Remaining int    `json:"remaining_queries"`
				}
				require.NoError(t, json.Unmarshal([]byte(worker.read(ctx, t, nativePrefix+".entered.json")), &checkpoint))
				require.Equal(t, traceID, checkpoint.Trace)
				require.Equal(t, "between_vector_batches", checkpoint.Position)
				require.Equal(t, 1, checkpoint.Completed)
				require.Equal(t, len(vectors)-1, checkpoint.Remaining)
			}
			require.Empty(t, events("t14-exit"), "worker already exited")
			reason := "cancel long Search during " + stage
			rest.cancel(t, ctx, operator, requestID, reason)
			requireRunningRequestCanceled(t, receiveRunningRequestResult(t, ctx, done), reason)
			exit := waitEvent("t14-exit")
			require.Equal(t, start.Task, exit.Task)
			require.NotZero(t, start.Node)
			require.Equal(t, start.Node, exit.Node)
			require.NotEmpty(t, start.Clock)
			require.Equal(t, start.Clock, exit.Clock)
			require.True(t, exit.Canceled)
			require.False(t, exit.CompletedNormally)
			require.Less(t, start.Started, exit.Exited)
			if stage == "waiting" {
				require.Less(t, start.Started, exit.CancelArrived)
				require.LessOrEqual(t, exit.CancelArrived, exit.Exited)
				require.True(t, exit.WaitEndedByCancel)
			} else {
				require.True(t, start.Exclusive && exit.Exclusive)
				logs, err := worker.logs(ctx)
				require.NoError(t, err, logs)
				found := false
				for _, line := range strings.Split(logs, "\n") {
					if strings.Contains(line, traceID) &&
						((strings.Contains(line, "Operator::GetOutput failed") && strings.Contains(line, "cancelled by the caller")) ||
							(strings.Contains(line, "Operator::GetOutput cancelled") && strings.Contains(line, "segcoreCode=2038") &&
								strings.Contains(line, "Operator:PhyVectorSearchNode"))) {
						found = true
						break
					}
				}
				require.True(t, found, "missing native cancellation for trace %s", traceID)
				if stage == "compute_log" {
					var checkpoint struct {
						Trace    string `json:"trace_id"`
						Canceled bool   `json:"canceled"`
					}
					require.NoError(t, json.Unmarshal([]byte(worker.read(ctx, t, nativePrefix+".canceled.json")), &checkpoint))
					require.Equal(t, traceID, checkpoint.Trace)
					require.True(t, checkpoint.Canceled)
					require.Empty(t, worker.read(ctx, t, nativePrefix+".released.json"))
				}
			}
			require.Len(t, events("t14-start"), 1, "unexpected worker restart")
			require.Empty(t, list())
			control, err := search(ctx, 1)
			require.NoError(t, err)
			require.Len(t, control, 1)
			require.Equal(t, baseline[0].IDs, control[0].IDs)
			require.InDeltaSlice(t, baseline[0].Scores, control[0].Scores, 1e-5)
		})
	}
}

type runningSearchREST struct {
	uri, token string
}

type runningSearchRESTRow struct {
	ID          string  `json:"requestId"`
	Trace       string  `json:"traceId"`
	Type        string  `json:"type"`
	Cancellable bool    `json:"cancellable"`
	TaskIDs     []int64 `json:"taskIds"`
}

type runningSearchRESTResult struct {
	Requests     []runningSearchRESTRow `json:"requests"`
	Canceled     []runningSearchRESTRow `json:"canceled"`
	NotFound     []string               `json:"notFound"`
	Undetermined []string               `json:"undetermined"`
	Nodes        []struct {
		Code          int  `json:"code"`
		Unimplemented bool `json:"unimplemented"`
	} `json:"nodeResults"`
}

func (r runningSearchREST) post(t *testing.T, ctx context.Context, action string, payload map[string]any) runningSearchRESTResult {
	t.Helper()
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.uri+"/v2/vectordb/requests/running/"+action, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	if r.token != "" {
		req.Header.Set("Authorization", "Bearer "+r.token)
	}
	response, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	require.NoError(t, err)
	defer response.Body.Close()
	require.Equal(t, http.StatusOK, response.StatusCode)
	var reply struct {
		Code *int                    `json:"code"`
		Data runningSearchRESTResult `json:"data"`
	}
	require.NoError(t, json.NewDecoder(response.Body).Decode(&reply))
	require.NotNil(t, reply.Code)
	require.Zero(t, *reply.Code)
	require.NotEmpty(t, reply.Data.Nodes)
	for _, node := range reply.Data.Nodes {
		require.Zero(t, node.Code)
		require.False(t, node.Unimplemented)
	}
	return reply.Data
}

func runRunningRequestCheckpointTransports(t *testing.T, check func(*testing.T, *runningSearchREST)) {
	t.Helper()
	t.Run("go", func(t *testing.T) { check(t, nil) })
	t.Run("rest", func(t *testing.T) {
		uri := strings.TrimRight(os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_REST_URI"), "/")
		if uri == "" {
			t.Skip("requires MILVUS_RUNNING_REQUEST_CHECKPOINT_REST_URI")
		}
		check(t, &runningSearchREST{uri: uri, token: os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_REST_TOKEN")})
	})
}

func (r *runningSearchREST) list(t *testing.T, ctx context.Context, operator *client.Client, collection string) []*entity.RunningRequest {
	if r == nil {
		return runningRequestSpecialtyList(t, ctx, operator, collection)
	}
	data := r.post(t, ctx, "list", map[string]any{"collectionName": collection})
	rows := make([]*entity.RunningRequest, 0, len(data.Requests))
	for _, row := range data.Requests {
		rows = append(rows, &entity.RunningRequest{
			ID: row.ID, TraceID: row.Trace, Type: row.Type, Cancellable: row.Cancellable, TaskIDs: row.TaskIDs,
		})
	}
	return rows
}

func (r *runningSearchREST) cancel(t *testing.T, ctx context.Context, operator *client.Client, id, reason string) {
	if r == nil {
		cancelRunningRequestSpecialty(t, ctx, operator, id, reason)
		return
	}
	data := r.post(t, ctx, "cancel", map[string]any{"requestIds": []string{id}, "reason": reason})
	require.Len(t, data.Canceled, 1)
	require.Equal(t, id, data.Canceled[0].ID)
	require.Empty(t, data.NotFound)
	require.Empty(t, data.Undetermined)
}
