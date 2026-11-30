//go:build running_requests_l3

package testcases

import (
	"context"
	"encoding/json"
	"fmt"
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
	worker := newRunningRequestEvidencePod(t, "T14_WORKER", "querynode")
	for _, stage := range []string{"waiting", "computing"} {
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
			var requestID string
			require.Eventually(t, func() bool {
				response, err := operator.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(collection.Name))
				if err != nil || len(response.NodeResults) == 0 || len(response.Requests) != 1 {
					return false
				}
				for _, node := range response.NodeResults {
					if node.Err != nil || node.Unimplemented {
						return false
					}
				}
				row := response.Requests[0]
				if row.TraceID == traceID && row.Type == "Search" && row.Cancellable {
					requestID = row.ID
				}
				return requestID != ""
			}, 10*time.Second, 20*time.Millisecond)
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
			require.Empty(t, events("t14-exit"), "worker already exited")
			reason := "cancel long Search during " + stage
			cancelRunningRequestSpecialty(t, ctx, operator, requestID, reason)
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
					if strings.Contains(line, "["+traceID+"]") && strings.Contains(line, "[CGO] [exec/Driver.cpp:") &&
						strings.Contains(line, "Operator::GetOutput failed") && strings.Contains(line, "cancelled by the caller") {
						found = true
						break
					}
				}
				require.True(t, found, "missing native cancellation for trace %s", traceID)
			}
			require.Len(t, events("t14-start"), 1, "unexpected worker restart")
			require.Empty(t, runningRequestSpecialtyList(t, ctx, operator, collection.Name))
			control, err := search(ctx, 1)
			require.NoError(t, err)
			require.Len(t, control, 1)
			require.Equal(t, baseline[0].IDs, control[0].IDs)
			require.InDeltaSlice(t, baseline[0].Scores, control[0].Scores, 1e-5)
		})
	}
}
