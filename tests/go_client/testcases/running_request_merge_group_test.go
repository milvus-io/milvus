//go:build running_requests_l3

package testcases

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/entity"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

func TestGoCancelMergedSearchGroupMember(t *testing.T) {
	runRunningRequestCheckpointTransports(t, checkGoCancelMergedSearchGroupMember)
}

func checkGoCancelMergedSearchGroupMember(t *testing.T, rest *runningSearchREST) {
	if os.Getenv("RR_QUERY_PATH") != "legacy" {
		t.Skip("requires a checkpoint build that uses the legacy QueryNode search scheduler")
	}
	worker := newRunningRequestEvidencePod(t, "MERGE_WORKER", "querynode")
	for _, phase := range []string{"queued", "executing"} {
		t.Run(phase, func(t *testing.T) {
			ctx, stop := context.WithTimeout(context.Background(), 3*time.Minute)
			defer stop()
			app, operator, collection := setupRunningRequestSpecialty(t, ctx, true)
			vectors := hp.GenSearchVectors(1, common.DefaultDim, entity.FieldTypeFloatVector)
			search := func(ctx context.Context) ([]client.ResultSet, error) {
				return app.Search(ctx, client.NewSearchOption(collection.Name, 10, vectors).
					WithANNSField(common.DefaultFloatVecFieldName).WithConsistencyLevel(entity.ClEventually))
			}
			baseline, err := search(ctx)
			require.NoError(t, err)
			require.Len(t, baseline, 1)
			require.Equal(t, 10, baseline[0].ResultCount)

			const root = "/tmp/milvus-rr19"
			config := fmt.Sprintf(`{"collection_id":%d,"expires":%d,"stage":%q}`,
				collection.ID, time.Now().Add(2*time.Minute).Unix(), phase)
			worker.mustRun(t, ctx, "mkdir", "-p", root)
			worker.mustRun(t, ctx, "sh", "-c", `cd "$1" && set -C && umask 077 &&
				test ! -e t10.jsonl && test ! -e t10.release && test ! -e t10.finish &&
				printf '%s\n' "$2" > t10.json`, "sh", root, config)
			t.Cleanup(func() {
				worker.mustRun(t, context.Background(), "rm", "-f", root+"/t10.json", root+"/t10.jsonl",
					root+"/t10.release", root+"/t10.finish")
			})

			type outcome struct {
				results []client.ResultSet
				err     error
			}
			traces := []string{client.NewClientRequestID(), client.NewClientRequestID()}
			done := make(map[string]<-chan outcome, len(traces))
			for _, traceID := range traces {
				result := make(chan outcome, 1)
				done[traceID] = result
				go func() {
					results, err := search(client.WithClientRequestID(ctx, traceID))
					result <- outcome{results, err}
				}()
			}
			wait := func(ready func([]runningRequestSpecialtyEvent) bool) {
				waitRunningRequestEvidence(t, ctx, worker, root+"/t10.jsonl", ready)
			}
			var group runningRequestSpecialtyEvent
			wait(func(events []runningRequestSpecialtyEvent) bool {
				for _, event := range events {
					if event.Event == "merged" {
						require.ElementsMatch(t, traces, event.Traces)
						require.NotEmpty(t, event.GroupID)
						require.Contains(t, traces, event.LeaderTrace)
						group = event
						return true
					}
				}
				return false
			})
			rows := rest.list(t, ctx, operator, collection.Name)
			require.Len(t, rows, 2)
			ids := make(map[string]string)
			for _, row := range rows {
				require.Equal(t, "Search", row.Type)
				require.Contains(t, traces, row.TraceID)
				require.NotContains(t, ids, row.TraceID)
				ids[row.TraceID] = row.ID
			}
			require.NotEqual(t, ids[traces[0]], ids[traces[1]])

			target := group.LeaderTrace
			if phase == "executing" {
				for _, traceID := range traces {
					if traceID != group.LeaderTrace {
						target = traceID
					}
				}
				worker.mustRun(t, ctx, "touch", root+"/t10.release")
				wait(func(events []runningRequestSpecialtyEvent) bool {
					for _, event := range events {
						if event.Event == "executing" {
							return true
						}
					}
					return false
				})
			}
			reason := "cancel one member of a merged Search group"
			rest.cancel(t, ctx, operator, ids[target], reason)
			wait(func(events []runningRequestSpecialtyEvent) bool {
				for _, event := range events {
					if event.Event == "cancel_arrived" && event.Trace == target {
						return true
					}
				}
				return false
			})
			worker.mustRun(t, ctx, "touch", root+"/t10.release", root+"/t10.finish")
			for _, traceID := range traces {
				result := receiveRunningRequestResult(t, ctx, done[traceID])
				if traceID == target {
					requireRunningRequestCanceled(t, result.err, reason)
				} else {
					require.NoError(t, result.err)
					require.Len(t, result.results, 1)
					require.Equal(t, baseline[0].IDs, result.results[0].IDs)
					require.InDeltaSlice(t, baseline[0].Scores, result.results[0].Scores, 1e-5)
				}
			}
			wait(func(events []runningRequestSpecialtyEvent) bool {
				finished := make(map[string]bool)
				pruned := false
				for _, event := range events {
					if event.Event == "done" || event.Event == "pruned" {
						finished[event.Trace] = true
					}
					if event.Event == "pruned" && event.Trace == target {
						pruned = true
					}
				}
				return finished[traces[0]] && finished[traces[1]] && (phase != "queued" || pruned)
			})
			require.Empty(t, rest.list(t, ctx, operator, collection.Name))
		})
	}
}
