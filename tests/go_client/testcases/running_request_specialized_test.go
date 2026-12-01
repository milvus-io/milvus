//go:build running_requests_l3

package testcases

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/base"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

type runningRequestEvidencePod struct {
	namespace, name, container string
}

func newRunningRequestEvidencePod(t *testing.T, role, container string) runningRequestEvidencePod {
	t.Helper()
	pod := runningRequestEvidencePod{
		namespace: os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_NAMESPACE"),
		name:      os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_" + role + "_POD"),
		container: container,
	}
	if pod.name == "" {
		t.Skipf("requires an explicit %s checkpoint Pod", role)
	}
	if configured := os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_" + role + "_CONTAINER"); configured != "" {
		pod.container = configured
	}
	require.NotEmpty(t, pod.namespace)
	return pod
}

func (p runningRequestEvidencePod) run(ctx context.Context, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	prefix := []string{"-n", p.namespace, "exec", p.name, "-c", p.container, "--"}
	out, err := exec.CommandContext(ctx, "kubectl", append(prefix, args...)...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func (p runningRequestEvidencePod) logs(ctx context.Context) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "kubectl", "-n", p.namespace, "logs", p.name,
		"-c", p.container, "--since=3m").CombinedOutput()
	return string(out), err
}

func (p runningRequestEvidencePod) mustRun(t *testing.T, ctx context.Context, args ...string) {
	t.Helper()
	out, err := p.run(ctx, args...)
	require.NoError(t, err, out)
}

func (p runningRequestEvidencePod) read(ctx context.Context, t *testing.T, path string) string {
	t.Helper()
	// A missing event file is normal until the associated checkpoint writes it.
	out, err := p.run(ctx, "sh", "-c", `if [ -f "$1" ]; then cat "$1"; fi`, "sh", path)
	require.NoError(t, err, out)
	return out
}

func (p runningRequestEvidencePod) arm(t *testing.T, ctx context.Context, gate string) {
	t.Helper()
	p.mustRun(t, ctx, "mkdir", "-m", "700", gate)
	t.Cleanup(func() {
		p.mustRun(t, context.Background(), "rm", "-f", gate+"/armed", gate+"/events", gate+"/release")
		p.mustRun(t, context.Background(), "rmdir", gate)
	})
	p.mustRun(t, ctx, "touch", gate+"/armed")
}

func setupRunningRequestSpecialty(t *testing.T, ctx context.Context, load bool) (*base.MilvusClient, *client.Client, *entity.Collection) {
	t.Helper()
	cfg := hp.GetDefaultClientConfig()
	cfg.Address = os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_PROXY_URI")
	require.NotEmpty(t, cfg.Address)
	app := hp.CreateMilvusClient(ctx, t, cfg)
	operatorCfg := *cfg
	if address := os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_OPERATOR_URI"); address != "" {
		operatorCfg.Address = address
	}
	operator := hp.CreateMilvusClient(ctx, t, &operatorCfg)
	name := "running_requests_l1_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, app, hp.NewCreateCollectionParams(hp.Int64Vec),
		hp.TNewFieldsOption(), hp.TNewSchemaOption().TWithName(name), hp.TWithShardNum(1))
	require.Equal(t, name, schema.CollectionName)
	prepare.InsertData(ctx, t, app, hp.NewInsertParams(schema), hp.TNewDataOption().TWithNb(3000))
	prepare.FlushData(ctx, t, app, name)
	prepare.CreateIndex(ctx, t, app, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{
		common.DefaultFloatVecFieldName: index.NewFlatIndex(entity.L2),
	}))
	if load {
		prepare.Load(ctx, t, app, hp.NewLoadParams(name))
	}
	collection, err := app.DescribeCollection(ctx, client.NewDescribeCollectionOption(name))
	require.NoError(t, err)
	return app, operator.Client, collection
}

func runningRequestSpecialtyList(t *testing.T, ctx context.Context, operator *client.Client, name string) []*entity.RunningRequest {
	t.Helper()
	result, err := operator.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(name))
	require.NoError(t, err)
	require.NotEmpty(t, result.NodeResults)
	for _, node := range result.NodeResults {
		require.NoError(t, node.Err)
		require.False(t, node.Unimplemented)
	}
	return result.Requests
}

func cancelRunningRequestSpecialty(t *testing.T, ctx context.Context, operator *client.Client, id, reason string) {
	t.Helper()
	result, err := operator.CancelRequests(ctx, client.NewCancelRequestsOption(id).WithReason(reason))
	require.NoError(t, err)
	require.Len(t, result.Canceled, 1)
	require.Equal(t, id, result.Canceled[0].ID)
	require.Empty(t, result.NotFound)
	require.Empty(t, result.Undetermined)
	for _, node := range result.NodeResults {
		require.NoError(t, node.Err)
		require.False(t, node.Unimplemented)
	}
}

func requireRunningRequestCanceled(t *testing.T, err error, reason string) {
	t.Helper()
	var coded interface{ Code() int32 }
	require.ErrorContains(t, err, reason)
	require.True(t, errors.As(err, &coded), "error has no server code: %v", err)
	require.EqualValues(t, 3002, coded.Code())
}

func receiveRunningRequestResult[T any](t *testing.T, ctx context.Context, done <-chan T) T {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-ctx.Done():
		t.Fatalf("request did not finish: %v", ctx.Err())
		var zero T
		return zero
	}
}

type runningRequestSpecialtyEvent struct {
	Event       string   `json:"event"`
	Trace       string   `json:"trace"`
	TaskID      string   `json:"task_id"`
	Canceled    bool     `json:"canceled"`
	Traces      []string `json:"traces"`
	LeaderTrace string   `json:"leader_trace"`
	GroupID     string   `json:"group_id"`
}

func waitRunningRequestEvidence(t *testing.T, ctx context.Context, pod runningRequestEvidencePod,
	file string, ready func([]runningRequestSpecialtyEvent) bool,
) []runningRequestSpecialtyEvent {
	t.Helper()
	var events []runningRequestSpecialtyEvent
	for deadline := time.Now().Add(25 * time.Second); time.Now().Before(deadline) && ctx.Err() == nil; {
		events = nil
		for _, line := range strings.Split(pod.read(ctx, t, file), "\n") {
			if line == "" {
				continue
			}
			var event runningRequestSpecialtyEvent
			require.NoError(t, json.Unmarshal([]byte(line), &event), line)
			events = append(events, event)
		}
		if ready(events) {
			return events
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("required checkpoint evidence missing from %s: %+v", file, events)
	return nil
}

func TestGoCancelHybridSearchWorkerStreams(t *testing.T) {
	runRunningRequestCheckpointTransports(t, checkGoCancelHybridSearchWorkerStreams)
}

func checkGoCancelHybridSearchWorkerStreams(t *testing.T, rest *runningSearchREST) {
	worker := newRunningRequestEvidencePod(t, "HYBRID_WORKER", "querynode")
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Minute)
	defer stop()
	app, operator, collection := setupRunningRequestSpecialty(t, ctx, true)
	gate := "/tmp/milvus-go-rr-hybrid-" + strconv.FormatInt(collection.ID, 10)
	field := common.DefaultFloatVecFieldName
	vectors := hp.GenSearchVectors(2, common.DefaultDim, entity.FieldTypeFloatVector)
	hybrid := func(ctx context.Context) ([]client.ResultSet, error) {
		first := client.NewAnnRequest(field, 10, vectors[:1]...).WithFilter(common.DefaultInt64FieldName + " < 1500")
		second := client.NewAnnRequest(field, 10, vectors[1:]...).WithFilter(common.DefaultInt64FieldName + " >= 1500")
		return app.HybridSearch(ctx, client.NewHybridSearchOption(collection.Name, 10, first, second).
			WithReranker(client.NewRRFReranker()).WithConsistencyLevel(entity.ClEventually))
	}
	baseline, err := hybrid(ctx)
	require.NoError(t, err)
	require.Len(t, baseline, 1)
	require.Equal(t, 10, baseline[0].ResultCount)
	worker.arm(t, ctx, gate)
	traceID := client.NewClientRequestID()
	done := make(chan error, 1)
	go func() {
		_, err := hybrid(client.WithClientRequestID(ctx, traceID))
		done <- err
	}()

	taskIDs := make(map[string]bool)
	waitRunningRequestEvidence(t, ctx, worker, gate+"/events", func(events []runningRequestSpecialtyEvent) bool {
		clear(taskIDs)
		for _, event := range events {
			require.Equal(t, traceID, event.Trace)
			require.Equal(t, "start", event.Event)
			require.NotEmpty(t, event.TaskID)
			require.False(t, taskIDs[event.TaskID], "duplicate worker stream")
			taskIDs[event.TaskID] = true
		}
		require.LessOrEqual(t, len(taskIDs), 2)
		return len(taskIDs) == 2
	})
	rows := rest.list(t, ctx, operator, collection.Name)
	require.Len(t, rows, 1)
	require.Equal(t, traceID, rows[0].TraceID)
	require.Equal(t, "HybridSearch", rows[0].Type)
	require.True(t, rows[0].Cancellable)
	require.Equal(t, collection.Name, rows[0].CollectionName)
	require.NotEmpty(t, rows[0].TaskIDs)
	reason := "cancel both HybridSearch worker streams"
	rest.cancel(t, ctx, operator, rows[0].ID, reason)
	requireRunningRequestCanceled(t, receiveRunningRequestResult(t, ctx, done), reason)
	waitRunningRequestEvidence(t, ctx, worker, gate+"/events", func(events []runningRequestSpecialtyEvent) bool {
		exited := make(map[string]bool)
		starts := 0
		for _, event := range events {
			require.Equal(t, traceID, event.Trace)
			require.True(t, taskIDs[event.TaskID], "unexpected worker stream")
			switch event.Event {
			case "start":
				starts++
			case "exit":
				require.True(t, event.Canceled)
				require.False(t, exited[event.TaskID])
				exited[event.TaskID] = true
			default:
				t.Fatalf("unexpected checkpoint event: %+v", event)
			}
		}
		require.Equal(t, 2, starts)
		return len(exited) == len(taskIDs)
	})
	require.Empty(t, rest.list(t, ctx, operator, collection.Name))
	worker.mustRun(t, ctx, "rm", "-f", gate+"/armed")
	control, err := hybrid(ctx)
	require.NoError(t, err)
	require.Len(t, control, 1)
	require.Equal(t, baseline[0].IDs, control[0].IDs)
	require.InDeltaSlice(t, baseline[0].Scores, control[0].Scores, 1e-5)
}

func TestGoCancelQueryWaitingForAutoLoad(t *testing.T) {
	coord := newRunningRequestEvidencePod(t, "QUERYCOORD", "mixcoord")
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Minute)
	defer stop()
	app, operator, collection := setupRunningRequestSpecialty(t, ctx, false)
	state, err := app.GetLoadState(ctx, client.NewGetLoadStateOption(collection.Name))
	require.NoError(t, err)
	require.Equal(t, entity.LoadStateNotLoad, state.State)
	gate := "/tmp/milvus-go-rr-autoload-" + strconv.FormatInt(collection.ID, 10)
	coord.arm(t, ctx, gate)

	pk := common.DefaultInt64FieldName
	query := func(ctx context.Context) (client.ResultSet, error) {
		return app.Query(ctx, client.NewQueryOption(collection.Name).WithFilter(fmt.Sprintf("%s == 0", pk)).
			WithOutputFields(pk).WithConsistencyLevel(entity.ClStrong))
	}
	traceID := client.NewClientRequestID()
	done := make(chan error, 1)
	go func() {
		_, err := query(client.WithClientRequestID(ctx, traceID))
		done <- err
	}()

	waitRunningRequestEvidence(t, ctx, coord, gate+"/events", func(events []runningRequestSpecialtyEvent) bool {
		return len(events) == 1 && events[0].Event == "waiting"
	})
	rows := runningRequestSpecialtyList(t, ctx, operator, collection.Name)
	require.Len(t, rows, 1)
	require.Equal(t, "Query", rows[0].Type)
	require.Equal(t, traceID, rows[0].TraceID)
	require.True(t, rows[0].Cancellable)
	require.Empty(t, rows[0].TaskIDs, "the Query task must not be enqueued during readiness wait")
	reason := "cancel Query waiting for automatic load"
	cancelRunningRequestSpecialty(t, ctx, operator, rows[0].ID, reason)
	requireRunningRequestCanceled(t, receiveRunningRequestResult(t, ctx, done), reason)
	waitRunningRequestEvidence(t, ctx, coord, gate+"/events", func(events []runningRequestSpecialtyEvent) bool {
		return len(events) == 2 && events[1].Event == "exit" && events[1].Canceled
	})
	require.Empty(t, runningRequestSpecialtyList(t, ctx, operator, collection.Name))
	// The shared load can proceed after its canceled waiter has exited.
	coord.mustRun(t, ctx, "touch", gate+"/release")
	control, err := query(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, control.ResultCount)
	id, err := control.GetColumn(pk).GetAsInt64(0)
	require.NoError(t, err)
	require.Zero(t, id)
}
