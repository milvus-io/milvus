package coordrecovery

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	grpc_retry "github.com/grpc-ecosystem/go-grpc-middleware/retry"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/crypto"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration"
	"github.com/milvus-io/milvus/tests/integration/cluster"
	"github.com/milvus-io/milvus/tests/integration/cluster/process"
)

type ddlRetrySuite struct {
	integration.MiniClusterSuite
}

func TestDDLRetry(t *testing.T) {
	// This cluster uses MinIO. Avoid EC2 discovery blocking background
	// index publication while the old coordinator drains its workers.
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	suite.Run(t, new(ddlRetrySuite))
}

func (s *ddlRetrySuite) SetupSuite() {
	// This single test replaces each coordinator. Reset would wait on
	// a standby's fixture client, which is bound to the former active.
	// TearDownSuite still stops every subprocess.
	s.WithOptions(integration.WithoutResetDeploymentWhenTestTearDown())
	s.WithMilvusConfig("mq.type", "woodpecker")
	// Multiple MixCoord processes share this network namespace. Each
	// advertises its actual ephemeral port through the session.
	s.WithMilvusConfig(paramtable.Get().RootCoordGrpcServerCfg.Port.Key, "0")
	s.WithMilvusConfig(paramtable.Get().MixCoordCfg.EnableActiveStandby.Key, "true")
	s.WithMilvusConfig(paramtable.Get().RootCoordCfg.DmlChannelNum.Key, "2")
	s.MiniClusterSuite.SetupSuite()
}

func (s *ddlRetrySuite) create(ctx context.Context, name string) {
	schema, err := proto.Marshal(integration.ConstructSchema(name, 8, true))
	s.Require().NoError(err)
	resp, err := s.Cluster.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: name, Schema: schema, ShardsNum: 1})
	s.Require().NoError(merr.CheckRPCCall(resp, err))
	s.Require().NotContains(resp.GetExtraInfo(), "milvus.created-collection-id")
}

func (s *ddlRetrySuite) insert(ctx context.Context, name string) {
	client := s.Cluster.MilvusClient
	inserted, err := client.Insert(ctx, &milvuspb.InsertRequest{
		CollectionName: name, NumRows: 10, FieldsData: []*schemapb.FieldData{integration.NewFloatVectorFieldData(integration.FloatVecField, 10, 8)},
	})
	s.Require().NoError(merr.CheckRPCCall(inserted, err))
	flush, err := client.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
	s.Require().NoError(merr.CheckRPCCall(flush, err))
	s.WaitForFlush(ctx, flush.GetCollSegIDs()[name].GetData(), flush.GetCollFlushTs()[name], "", name)
}

type concurrentWrite struct {
	kind message.MessageTypeWithVersion
	call func() error
}

// Freeze the only streaming node and wait for both kinds of pending
// task in the catalog. Snapshot workers send requests without a user key.
// The concurrent write uses a caller key to also verify later resubmission.
func (s *ddlRetrySuite) interruptWrites(ctx context.Context, active *process.MixcoordProcess, name, prefix string, count int, crash bool, write concurrentWrite) *process.MixcoordProcess {
	c := s.Cluster
	standby := c.AddMixCoord(cluster.WithoutWaitForReady())
	// The test process client resolves the *current* active address. Check
	// the session itself to prove that a distinct standby is present.
	session := path.Join(c.RootPath(), "meta", sessionutil.DefaultServiceRoot, "mixcoord")
	isOwner := func(key string) bool {
		resp, err := c.EtcdCli.Get(ctx, key)
		if err != nil || len(resp.Kvs) != 1 {
			return false
		}
		var owner sessionutil.SessionRaw
		return json.Unmarshal(resp.Kvs[0].Value, &owner) == nil && owner.ServerID == standby.GetNodeID()
	}
	s.Require().Eventually(func() bool { return isOwner(session + "-" + strconv.FormatInt(standby.GetNodeID(), 10)) }, 30*time.Second, 100*time.Millisecond, "standby did not register")
	sn, err := os.FindProcess(c.DefaultStreamingNode().PID())
	s.Require().NoError(err)
	defer sn.Release()
	s.Require().NoError(sn.Signal(syscall.SIGSTOP))
	paused := true
	defer func() {
		if paused {
			_ = sn.Signal(syscall.SIGCONT)
		}
	}()
	names := make([]string, count)
	expected := make(map[string]int, count)
	for i := range names {
		names[i] = prefix + "_" + strconv.Itoa(i)
		expected[names[i]] = 1
	}
	workers := min(6, count)
	done := make(chan error, workers+1)
	go func() { done <- write.call() }()
	for worker := range workers {
		go func() {
			for i := worker; i < count; i += workers {
				// The fixture normally retries Unavailable up to six times.
				// Only Proxy may reissue the internal RPC under test.
				resp, err := c.MilvusClient.CreateSnapshot(ctx, &milvuspb.CreateSnapshotRequest{
					CollectionName: name, Name: names[i],
				}, grpc_retry.Disable())
				if err := merr.CheckRPCCall(resp, err); err != nil {
					done <- merr.Wrapf(err, "create %s", names[i])
					return
				}
			}
			done <- nil
		}()
	}
	catalog := streamingcoord.NewCataLog(etcdkv.NewEtcdKV(c.EtcdCli, path.Join(c.RootPath(), "meta")))
	var id, writeID uint64
	var snapshot string
	var writeCount int
	s.Require().Eventually(func() bool {
		rows, err := catalog.ListBroadcastTask(ctx)
		if err != nil {
			return false
		}
		writeCount, writeID, id = 0, 0, 0
		for _, row := range rows {
			msg := message.NewBroadcastMutableMessageBeforeAppend(row.Message.Payload, row.Message.Properties)
			pending := row.GetState() == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING
			if msg.MessageTypeWithVersion() == write.kind {
				writeCount++
				if pending {
					writeID = msg.BroadcastHeader().BroadcastID
				}
			}
			if !pending {
				continue
			}
			if msg.MessageTypeWithVersion() == message.MessageTypeCreateSnapshotV2 {
				creation, err := message.AsBroadcastCreateSnapshotMessageV2(msg)
				if err == nil && expected[creation.Header().GetName()] == 1 {
					snapshot = creation.Header().GetName()
					id = msg.BroadcastHeader().BroadcastID
				}
			}
		}
		return id != 0 && writeID != 0
	}, 5*time.Second, 20*time.Millisecond, "expected both snapshot and %s to be registered", write.kind)
	s.T().Logf("interrupting active %d with standby %d, pending snapshot %d and %s %d, crash=%v", active.GetNodeID(), standby.GetNodeID(), id, write.kind, writeID, crash)
	var stopped chan error
	if crash {
		var exit *exec.ExitError
		s.Require().ErrorAs(active.Kill(), &exit)
	} else {
		// MixCoord stops the broadcaster before closing its gRPC listener.
		// Resume the streaming node at that boundary so unrelated index
		// publications can finish during DataCoord shutdown.
		address, err := active.GetAddress(ctx)
		s.Require().NoError(err)
		dial := func() error {
			d := net.Dialer{Timeout: time.Second}
			conn, err := d.DialContext(ctx, "tcp", address)
			if err != nil {
				return err
			}
			return conn.Close()
		}
		s.Require().NoError(dial())
		stopped = make(chan error, 1)
		go func() { stopped <- active.Stop() }()
		s.Require().Eventually(func() bool { return errors.Is(dial(), syscall.ECONNREFUSED) }, 8*time.Second, 25*time.Millisecond, "active gRPC listener still open")
	}
	s.Require().NoError(sn.Signal(syscall.SIGCONT))
	paused = false
	if stopped != nil {
		s.Require().NoError(<-stopped)
	}
	s.Require().Eventually(func() bool { return isOwner(session) }, 45*time.Second, 100*time.Millisecond, "standby did not take over")
	for range workers + 1 {
		select {
		case err := <-done:
			s.Require().NoError(err)
		case <-ctx.Done():
			s.FailNow("Proxy did not finish the original request")
		}
	}
	rows, err := catalog.ListBroadcastTask(ctx)
	s.Require().NoError(err)
	matches := make(map[string]int, count)
	var replayed int
	var completed bool
	for _, row := range rows {
		msg := message.NewBroadcastMutableMessageBeforeAppend(row.Message.Payload, row.Message.Properties)
		if msg.MessageTypeWithVersion() == write.kind {
			replayed++
			if msg.BroadcastHeader().BroadcastID == writeID {
				completed = row.GetState() == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE
			}
		}
		if msg.MessageTypeWithVersion() != message.MessageTypeCreateSnapshotV2 {
			continue
		}
		original, err := message.AsBroadcastCreateSnapshotMessageV2(msg)
		s.Require().NoError(err)
		key := original.Header().GetName()
		if key == snapshot {
			s.Require().Equal(id, msg.BroadcastHeader().BroadcastID)
		}
		if expected[key] == 1 {
			matches[key]++
			s.Require().Equal(streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE, row.GetState())
		}
	}
	s.Require().True(completed, "original %s broadcast %d did not complete", write.kind, writeID)
	s.Require().Equal(writeCount, replayed, "retry must not add a second %s broadcast", write.kind)
	s.Require().Equal(expected, matches)
	s.T().Logf("verified %d distinct snapshot broadcasts after %d took over", count, standby.GetNodeID())
	return standby
}

// Submit these writes on the first leader and replay them after the last
// failover. The finished export keeps its job ID. File registration and
// removal must leave the replacement under the same name alone.
func (s *ddlRetrySuite) submitExport(ctx context.Context, source string) func() {
	client := s.Cluster.MilvusClient
	cm := s.Cluster.ChunkManager
	prefix := path.Join(s.Cluster.RootPath(), "ddl_export")
	s.T().Cleanup(func() {
		s.NoError(cm.RemoveWithPrefix(context.Background(), prefix+"/"))
	})
	req := &milvuspb.ExportSnapshotRequest{
		CollectionName: source, Name: "first",
		TargetS3Path: "s3://" + paramtable.Get().MinioCfg.BucketName.GetValue() + "/" + prefix,
	}
	job, err := client.ExportSnapshot(ctx, req)
	s.Require().NoError(merr.CheckRPCCall(job, err))
	s.Require().Positive(job.GetJobId())
	s.Require().Eventually(func() bool {
		state, err := client.GetExportSnapshotState(ctx, &milvuspb.GetExportSnapshotStateRequest{JobId: job.GetJobId()})
		return merr.CheckRPCCall(state, err) == nil && state.GetInfo().GetState() == milvuspb.ExportSnapshotState_ExportSnapshotCompleted
	}, time.Minute, 300*time.Millisecond, "export job %d did not finish", job.GetJobId())
	return func() {
		replay, err := client.ExportSnapshot(ctx, req)
		s.Require().NoError(merr.CheckRPCCall(replay, err))
		s.Require().Equal(job.GetJobId(), replay.GetJobId())
	}
}

func (s *ddlRetrySuite) replaceFileResource(ctx context.Context) func() {
	client := s.Cluster.MilvusClient
	cm := s.Cluster.ChunkManager
	file := path.Join(s.Cluster.RootPath(), "file_resource", "ddl_words")
	s.Require().NoError(cm.Write(ctx, file, []byte("milvus\n")))
	s.T().Cleanup(func() { s.NoError(cm.Remove(context.Background(), file)) })
	add := &milvuspb.AddFileResourceRequest{Name: "ddl_words", Path: file}
	remove := &milvuspb.RemoveFileResourceRequest{Name: add.Name}
	resourceID := func() int64 {
		list, err := client.ListFileResources(ctx, &milvuspb.ListFileResourcesRequest{})
		s.Require().NoError(merr.CheckRPCCall(list, err))
		s.Require().Len(list.GetResources(), 1)
		return list.GetResources()[0].GetId()
	}
	addCtx := metadata.AppendToOutgoingContext(ctx, util.HeaderIdempotencyKey, "add-file")
	removeCtx := metadata.AppendToOutgoingContext(ctx, util.HeaderIdempotencyKey, "remove-file")
	s.Require().NoError(merr.CheckRPCCall(client.AddFileResource(addCtx, add)))
	old := resourceID()
	s.Require().NoError(merr.CheckRPCCall(client.RemoveFileResource(removeCtx, remove)))
	s.Require().NoError(merr.CheckRPCCall(client.AddFileResource(ctx, add)))
	replacement := resourceID()
	s.Require().NotEqual(old, replacement)
	return func() {
		s.Require().NoError(merr.CheckRPCCall(client.AddFileResource(addCtx, add)))
		s.Require().NoError(merr.CheckRPCCall(client.RemoveFileResource(removeCtx, remove)))
		s.Require().Equal(replacement, resourceID())
		s.Require().NoError(merr.CheckRPCCall(client.RemoveFileResource(ctx, remove)))
	}
}

type ddlRESTResponse struct {
	Code    *int32 `json:"code"`
	Message string `json:"message"`
	Data    struct {
		JobID json.Number `json:"jobId"`
	} `json:"data"`
}

func (s *ddlRetrySuite) rest(ctx context.Context, route, key, db, body string, want int32) ddlRESTResponse {
	s.T().Helper()
	url := fmt.Sprintf("http://localhost:%d%s", paramtable.ProxyExternalPort, route)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(body))
	s.Require().NoError(err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("DB-Name", db)
	resp, err := http.DefaultClient.Do(req)
	s.Require().NoError(err)
	defer resp.Body.Close()
	s.Require().Equal(http.StatusOK, resp.StatusCode)
	var result ddlRESTResponse
	s.Require().NoError(json.NewDecoder(resp.Body).Decode(&result))
	s.Require().NotNil(result.Code)
	s.Require().Equal(want, *result.Code, "%s: %s", route, result.Message)
	return result
}

// Exercise both the plain Status and AlterStatus forms through the public
// API. On retry each new field already exists in the current schema.
func (s *ddlRetrySuite) prepareSchemaRetries(ctx context.Context, name string) func() {
	client := s.Cluster.MilvusClient
	keyed := func(key string) context.Context {
		return metadata.AppendToOutgoingContext(ctx, util.HeaderIdempotencyKey, key)
	}
	field := func(name string) []byte {
		data, err := proto.Marshal(&schemapb.FieldSchema{Name: name, DataType: schemapb.DataType_Int64, Nullable: true})
		s.Require().NoError(err)
		return data
	}
	add := &milvuspb.AddCollectionFieldRequest{CollectionName: name, Schema: field("extra")}
	addStruct := &milvuspb.AddCollectionStructFieldRequest{
		CollectionName: name,
		StructArrayFieldSchema: &schemapb.StructArrayFieldSchema{
			Name: "events", Nullable: true, Fields: []*schemapb.FieldSchema{{
				Name: "value", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "8"}},
			}},
		},
	}
	alter := &milvuspb.AlterCollectionSchemaRequest{
		CollectionName: name,
		Action: &milvuspb.AlterCollectionSchemaRequest_Action{Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
			AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{{
				FieldSchema: &schemapb.FieldSchema{Name: "score", DataType: schemapb.DataType_Int64, Nullable: true},
			}}},
		}},
	}
	apply := func() {
		s.Require().NoError(merr.CheckRPCCall(client.AddCollectionField(keyed("add"), add)))
		s.Require().NoError(merr.CheckRPCCall(client.AddCollectionStructField(keyed("add-struct"), addStruct)))
		reply, err := client.AlterCollectionSchema(keyed("alter-schema"), alter)
		s.Require().NoError(err)
		s.Require().NotNil(reply.GetAlterStatus())
		s.Require().NoError(merr.Error(reply.GetAlterStatus()))
	}
	apply()
	return func() {
		apply()
		s.Require().ErrorIs(merr.CheckRPCCall(client.AddCollectionField(keyed("other-add"), add)), merr.ErrParameterInvalid)
		changed := &milvuspb.AddCollectionFieldRequest{CollectionName: name, Schema: field("changed")}
		s.Require().ErrorIs(merr.CheckRPCCall(client.AddCollectionField(keyed("add"), changed)), merr.ErrParameterInvalid)
	}
}

// Issue requests through both public transports. The original responses are
// deliberately ignored by the retries after coordinator replacement.
func (s *ddlRetrySuite) prepareProxyRetries(ctx context.Context) func() {
	client := s.Cluster.MilvusClient
	keyed := func(key string) context.Context {
		return metadata.AppendToOutgoingContext(ctx, util.HeaderIdempotencyKey, key)
	}
	const name = "ddl_field_retry"
	s.create(ctx, name)
	checkSchema := s.prepareSchemaRetries(ctx, name)
	drop := &milvuspb.DropIndexRequest{CollectionName: name, FieldName: integration.FloatVecField}
	s.Require().NoError(merr.CheckRPCCall(client.DropIndex(keyed("absent-index"), drop)))
	index := &milvuspb.CreateIndexRequest{
		CollectionName: name, FieldName: integration.FloatVecField, IndexName: "later",
		ExtraParams: integration.ConstructIndexParam(8, integration.IndexFaissIvfFlat, metric.L2),
	}
	s.Require().NoError(merr.CheckRPCCall(client.CreateIndex(ctx, index)))

	props := []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}}
	alter := &milvuspb.AlterCollectionRequest{CollectionName: name, Properties: props}
	alterIndex := &milvuspb.AlterIndexRequest{CollectionName: name, IndexName: index.IndexName, ExtraParams: props}
	s.Require().NoError(merr.CheckRPCCall(client.AlterCollection(keyed("alter-mmap"), alter)))
	s.Require().NoError(merr.CheckRPCCall(client.AlterIndex(keyed("alter-index"), alterIndex)))

	user := &milvuspb.CreateCredentialRequest{Username: "ddl_retry_user", Password: crypto.Base64Encode("initial_password")}
	s.Require().NoError(merr.CheckRPCCall(client.CreateCredential(ctx, user)))
	update := &milvuspb.UpdateCredentialRequest{
		Username: user.Username, OldPassword: user.Password, NewPassword: crypto.Base64Encode("updated_password"),
	}
	s.Require().NoError(merr.CheckRPCCall(client.UpdateCredential(keyed("change-password"), update)))

	const createRoute = "/v2/vectordb/collections/create"
	// A binary vector cannot take an L2 index. CreateCollection commits
	// but Proxy rejects the index before its first write. A same-schema
	// create under a second key takes the no-op receipt path instead.
	const body = `{"collectionName":"ddl_reused","schema":{"fields":[
		{"fieldName":"id","dataType":"Int64","isPrimary":true},
		{"fieldName":"floatVecField","dataType":"BinaryVector","elementTypeParams":{"dim":8}}
	]},"indexParams":[{"fieldName":"floatVecField","indexName":"v","metricType":"L2"}]}`
	invalid := merr.Code(merr.ErrParameterInvalid)
	createKeys := []string{"create-original", "create-existing"}
	for _, key := range createKeys {
		result := s.rest(ctx, createRoute, key, "default", body, invalid)
		s.Require().Contains(strings.ToLower(result.Message), "metric")
	}
	desc := &milvuspb.DescribeCollectionRequest{CollectionName: "ddl_reused"}
	original, err := client.DescribeCollection(ctx, desc)
	s.Require().NoError(merr.CheckRPCCall(original, err))
	s.Require().NoError(merr.CheckRPCCall(client.DropCollection(ctx, &milvuspb.DropCollectionRequest{CollectionName: "ddl_reused"})))
	s.create(ctx, "ddl_reused")
	replacement, err := client.DescribeCollection(ctx, desc)
	s.Require().NoError(merr.CheckRPCCall(replacement, err))
	s.Require().NotEqual(original.GetCollectionID(), replacement.GetCollectionID())
	return func() {
		checkSchema()
		// Replays recover the original result. New requests must still
		// observe the changed password and current load state.
		s.Require().NoError(merr.CheckRPCCall(client.UpdateCredential(keyed("change-password"), update)))
		s.Require().ErrorIs(merr.CheckRPCCall(client.UpdateCredential(keyed("new-change"), update)), merr.ErrPrivilegeNotAuthenticated)
		changed := proto.Clone(update).(*milvuspb.UpdateCredentialRequest)
		changed.NewPassword = crypto.Base64Encode("another_password")
		s.Require().ErrorIs(merr.CheckRPCCall(client.UpdateCredential(keyed("change-password"), changed)), merr.ErrParameterInvalid)
		s.Require().NoError(merr.CheckRPCCall(client.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})))
		s.WaitForLoad(ctx, name)
		s.Require().NoError(merr.CheckRPCCall(client.AlterCollection(keyed("alter-mmap"), alter)))
		s.Require().NoError(merr.CheckRPCCall(client.AlterIndex(keyed("alter-index"), alterIndex)))
		s.Require().ErrorIs(merr.CheckRPCCall(client.AlterCollection(keyed("new-alter"), alter)), merr.ErrCollectionLoaded)
		s.Require().ErrorIs(merr.CheckRPCCall(client.AlterIndex(keyed("new-alter-index"), alterIndex)), merr.ErrCollectionLoaded)
		s.Require().NoError(merr.CheckRPCCall(client.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{CollectionName: name})))
		s.Require().NoError(merr.CheckRPCCall(client.DropIndex(keyed("absent-index"), drop)))
		describe := &milvuspb.DescribeIndexRequest{CollectionName: name, IndexName: "later"}
		s.Require().NoError(merr.CheckRPCCall(client.DescribeIndex(ctx, describe)))
		s.Require().NoError(merr.CheckRPCCall(client.DropIndex(keyed("drop-later"), drop)))
		s.Require().ErrorIs(merr.CheckRPCCall(client.DescribeIndex(ctx, describe)), merr.ErrIndexNotFound)
		for _, key := range createKeys {
			result := s.rest(ctx, createRoute, key, "default", body, invalid)
			s.Require().Contains(result.Message, "idempotency key")
		}
		s.Require().ErrorIs(merr.CheckRPCCall(client.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{CollectionName: "ddl_reused", IndexName: "v"})), merr.ErrIndexNotFound)
	}
}

func (s *ddlRetrySuite) TestRecoveryAndLostReplies() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	keyed := func(key string) context.Context {
		return metadata.AppendToOutgoingContext(ctx, util.HeaderIdempotencyKey, key)
	}
	const name = "snapshot_source"
	const data = "truncate_target"
	client := s.Cluster.MilvusClient
	s.create(ctx, name)
	s.create(ctx, data)
	s.insert(ctx, name)
	s.insert(ctx, data)
	truncate := &milvuspb.TruncateCollectionRequest{DbName: util.DefaultDBName, CollectionName: data}
	drop := &milvuspb.DropSnapshotRequest{CollectionName: name, Name: "first"}
	dropped, err := client.DropSnapshot(keyed("no-op"), drop)
	s.Require().NoError(merr.CheckRPCCall(dropped, err))
	create := &milvuspb.CreateSnapshotRequest{CollectionName: name, Name: "first"}
	created, err := client.CreateSnapshot(keyed("create"), create)
	s.Require().NoError(merr.CheckRPCCall(created, err))
	pin := &milvuspb.PinSnapshotDataRequest{CollectionName: name, Name: "first", TtlSeconds: 300}
	pinned, err := client.PinSnapshotData(keyed("pin"), pin)
	s.Require().NoError(merr.CheckRPCCall(pinned, err))
	s.Require().NotZero(pinned.GetPinId())

	flushReq := &milvuspb.FlushRequest{CollectionNames: []string{name, data}}
	firstFlush, err := client.Flush(keyed("flush-both"), flushReq)
	s.Require().NoError(merr.CheckRPCCall(firstFlush, err))
	s.Require().Len(firstFlush.GetCollSealTimes(), 2)
	firstAll, err := client.FlushAll(keyed("flush-all"), &milvuspb.FlushAllRequest{})
	s.Require().NoError(merr.CheckRPCCall(firstAll, err))
	s.Require().NotEmpty(firstAll.GetFlushAllMsgs())
	restore := &milvuspb.RestoreSnapshotRequest{Name: "first", CollectionName: name, TargetCollectionName: "ddl_restored"}
	restored, err := client.RestoreSnapshot(keyed("restore"), restore)
	s.Require().NoError(merr.CheckRPCCall(restored, err))
	s.Require().Positive(restored.GetJobId())
	// Finish the separate copy job before suspending its streaming node.
	// A replay of Restore must recover this completed job, even after its
	// source pin is gone and the destination already exists.
	waitForRestore := func(jobID int64) {
		s.Require().Eventually(func() bool {
			state, err := client.GetRestoreSnapshotState(ctx, &milvuspb.GetRestoreSnapshotStateRequest{JobId: jobID})
			return merr.CheckRPCCall(state, err) == nil && state.GetInfo().GetState() == milvuspb.RestoreSnapshotState_RestoreSnapshotCompleted
		}, time.Minute, 300*time.Millisecond, "restore job %d did not finish", jobID)
	}
	waitForRestore(restored.GetJobId())

	partition := &milvuspb.CreatePartitionRequest{CollectionName: data, PartitionName: "extra"}
	const dbName = "ddl_reused_db"
	s.Require().NoError(merr.CheckRPCCall(client.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{DbName: dbName})))
	dbDrop := &milvuspb.DropDatabaseRequest{DbName: dbName}

	role := &milvuspb.CreateRoleRequest{Entity: &milvuspb.RoleEntity{Name: "ddl_retry_role"}}
	group := &milvuspb.CreateResourceGroupRequest{ResourceGroup: "ddl_retry_rg"}
	s.Require().NoError(merr.CheckRPCCall(client.CreateResourceGroup(keyed("group"), group)))
	s.Require().NoError(merr.CheckRPCCall(client.DropResourceGroup(ctx, &milvuspb.DropResourceGroupRequest{ResourceGroup: group.ResourceGroup})))

	// The legacy manifest RPC goes through DdQueue. Its terminal input
	// failure must survive failover without updating any real manifest.
	manifest := &milvuspb.BatchUpdateManifestRequest{
		CollectionName: name,
		Items:          []*milvuspb.BatchUpdateManifestItem{{SegmentId: -1, ManifestVersion: 1}},
	}
	s.Require().ErrorIs(merr.CheckRPCCall(client.BatchUpdateManifest(keyed("manifest"), manifest)), merr.ErrSegmentNotFound)

	checkExport := s.submitExport(keyed("export"), name)
	checkFile := s.replaceFileResource(ctx)
	checkProxy := s.prepareProxyRetries(ctx)
	active := s.Cluster.DefaultMixCoord()
	// Use a different collection from the snapshot workers so both
	// tasks can own their resource locks at the moment of failover.
	round := 0
	switchWith := func(kind message.MessageTypeWithVersion, call func() error) {
		active = s.interruptWrites(ctx, active, name, "switch_"+strconv.Itoa(round), 16, false, concurrentWrite{kind, call})
		round++
	}
	switchWith(message.MessageTypeTruncateCollectionV2, func() error {
		return merr.CheckRPCCall(client.TruncateCollection(keyed("cut"), truncate, grpc_retry.Disable()))
	})
	s.insert(ctx, data)
	switchWith(message.MessageTypeCreatePartitionV1, func() error {
		return merr.CheckRPCCall(client.CreatePartition(keyed("partition"), partition, grpc_retry.Disable()))
	})
	s.Require().NoError(merr.CheckRPCCall(client.DropPartition(ctx, &milvuspb.DropPartitionRequest{CollectionName: data, PartitionName: partition.PartitionName})))
	// REST v1 checks both objects. Only the original key may skip those
	// checks, even after failover and removal of the whole database.
	const dropRoute = "/v1/vector/collections/drop"
	droppedBody := fmt.Sprintf(`{"dbName":%q,"collectionName":"ddl_quick"}`, dbName)
	s.rest(ctx, "/v2/vectordb/collections/create", "quick", dbName, `{"collectionName":"ddl_quick","dimension":8}`, 0)
	s.rest(ctx, dropRoute, "drop", dbName, droppedBody, http.StatusOK)
	s.rest(ctx, dropRoute, "drop", dbName, droppedBody, http.StatusOK)
	s.rest(ctx, dropRoute, "other-drop", dbName, droppedBody, merr.Code(merr.ErrCollectionNotFound))
	switchWith(message.MessageTypeDropDatabaseV2, func() error {
		return merr.CheckRPCCall(client.DropDatabase(keyed("drop-db"), dbDrop, grpc_retry.Disable()))
	})
	s.rest(ctx, dropRoute, "drop", dbName, droppedBody, http.StatusOK)
	s.rest(ctx, dropRoute, "new-drop", dbName, droppedBody, merr.Code(merr.ErrDatabaseNotFound))
	s.Require().NoError(merr.CheckRPCCall(client.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{DbName: dbName})))
	switchWith(message.MessageTypeAlterRoleV2, func() error {
		return merr.CheckRPCCall(client.CreateRole(keyed("role"), role, grpc_retry.Disable()))
	})
	// DropPartition invalidated the schema. Populate Proxy's cache while
	// the streaming node can still serve the preflight for Flush and Index.
	describeIndex := &milvuspb.DescribeIndexRequest{CollectionName: data, IndexName: integration.FloatVecField}
	s.Require().ErrorIs(merr.CheckRPCCall(client.DescribeIndex(ctx, describeIndex)), merr.ErrIndexNotFound)
	one := &milvuspb.FlushRequest{CollectionNames: []string{data}}
	var sealed *milvuspb.FlushResponse
	switchWith(message.MessageTypeManualFlushV2, func() error {
		resp, err := client.Flush(keyed("seal"), one, grpc_retry.Disable())
		sealed = resp
		return merr.CheckRPCCall(resp, err)
	})
	index := &milvuspb.CreateIndexRequest{
		CollectionName: data, FieldName: integration.FloatVecField,
		ExtraParams: integration.ConstructIndexParam(8, integration.IndexFaissIvfFlat, metric.L2),
	}
	s.interruptWrites(ctx, active, name, "after_crash", 1, true, concurrentWrite{message.MessageTypeCreateIndexV2, func() error {
		return merr.CheckRPCCall(client.CreateIndex(keyed("index"), index, grpc_retry.Disable()))
	}})
	// The retry must return the server-assigned name even though the request omitted it.
	replayedIndex, err := client.CreateIndex(keyed("index"), index)
	s.Require().NoError(merr.CheckRPCCall(replayedIndex, err))
	s.Require().Equal(describeIndex.IndexName, replayedIndex.GetExtraInfo()[common.IndexNameKey])
	s.Require().NoError(merr.CheckRPCCall(client.DescribeIndex(ctx, describeIndex)))
	replayedSeal, err := client.Flush(keyed("seal"), one)
	s.Require().NoError(merr.CheckRPCCall(replayedSeal, err))
	s.Require().True(proto.Equal(sealed, replayedSeal))

	s.Require().ErrorIs(merr.CheckRPCCall(client.BatchUpdateManifest(keyed("manifest"), manifest)), merr.ErrSegmentNotFound)
	manifest.Items[0].ManifestVersion++
	s.Require().ErrorIs(merr.CheckRPCCall(client.BatchUpdateManifest(keyed("manifest"), manifest)), merr.ErrParameterInvalid)

	// A new RBAC request must still encounter the real duplicate role.
	s.Require().NoError(merr.CheckRPCCall(client.CreateRole(keyed("role"), role)))
	s.Require().ErrorIs(merr.CheckRPCCall(client.CreateRole(keyed("another-role"), role)), merr.ErrParameterInvalid)
	// A QueryCoord broadcast is unreplicable, but survives local failover.
	s.Require().NoError(merr.CheckRPCCall(client.CreateResourceGroup(keyed("group"), group)))
	groups, err := client.ListResourceGroups(ctx, &milvuspb.ListResourceGroupsRequest{})
	s.Require().NoError(merr.CheckRPCCall(groups, err))
	s.Require().NotContains(groups.GetResourceGroups(), group.ResourceGroup)
	replayedFlush, err := client.Flush(keyed("flush-both"), flushReq)
	s.Require().NoError(merr.CheckRPCCall(replayedFlush, err))
	s.Require().True(proto.Equal(firstFlush, replayedFlush), "Flush must return the original segment IDs, seal times and checkpoints for both collections")
	replayedAll, err := client.FlushAll(metadata.AppendToOutgoingContext(keyed("flush-all"), util.HeaderDBName, dbName), &milvuspb.FlushAllRequest{})
	s.Require().NoError(merr.CheckRPCCall(replayedAll, err))
	s.Require().True(proto.Equal(firstAll, replayedAll), "FlushAll must return the original WAL positions and cluster")
	s.Require().NoError(merr.CheckRPCCall(client.CreatePartition(keyed("partition"), partition)))
	has, err := client.HasPartition(ctx, &milvuspb.HasPartitionRequest{CollectionName: data, PartitionName: partition.PartitionName})
	s.Require().NoError(merr.CheckRPCCall(has, err))
	s.Require().False(has.GetValue(), "replaying CreatePartition must not resurrect a dropped partition")
	s.Require().NoError(merr.CheckRPCCall(client.DropDatabase(keyed("drop-db"), dbDrop)))
	s.Require().NoError(merr.CheckRPCCall(client.DescribeDatabase(ctx, &milvuspb.DescribeDatabaseRequest{DbName: dbName})))

	checkExport()
	checkFile()
	checkProxy()
	again, err := client.RestoreSnapshot(keyed("restore"), restore)
	s.Require().NoError(merr.CheckRPCCall(again, err))
	s.Require().Equal(restored.GetJobId(), again.GetJobId())
	const route = "/v2/vectordb/snapshots/restore"
	const body = `{"sourceDbName":"default","sourceCollectionName":"snapshot_source","snapshotName":"first","targetCollectionName":"restored_http"}`
	job := s.rest(ctx, route, "restore-http", "default", body, 0).Data.JobID
	jobID, err := job.Int64()
	s.Require().NoError(err)
	s.Require().Positive(jobID)
	s.Require().Equal(job, s.rest(ctx, route, "restore-http", "default", body, 0).Data.JobID)
	changedDB := s.rest(ctx, route, "restore-http", dbName, body, merr.Code(merr.ErrParameterInvalid))
	s.Require().Contains(changedDB.Message, "idempotency key")
	s.Require().Empty(changedDB.Data.JobID)
	waitForRestore(jobID)
	replay, err := client.PinSnapshotData(keyed("pin"), pin)
	s.Require().NoError(merr.CheckRPCCall(replay, err))
	s.Require().Equal(pinned.GetPinId(), replay.GetPinId())
	unpinned, err := client.UnpinSnapshotData(ctx, &milvuspb.UnpinSnapshotDataRequest{PinId: pinned.GetPinId()})
	s.Require().NoError(merr.CheckRPCCall(unpinned, err))
	dropped, err = client.DropSnapshot(keyed("no-op"), drop)
	s.Require().NoError(merr.CheckRPCCall(dropped, err))
	described, err := client.DescribeSnapshot(ctx, &milvuspb.DescribeSnapshotRequest{CollectionName: name, Name: "first"})
	s.Require().NoError(merr.CheckRPCCall(described, err), "retry of a no-op must not drop the replacement")
	created, err = client.CreateSnapshot(keyed("create"), create)
	s.Require().NoError(merr.CheckRPCCall(created, err))
	duplicate, err := client.CreateSnapshot(keyed("other"), create)
	s.Require().Error(merr.CheckRPCCall(duplicate, err), "different key must preserve AlreadyExists")
	conflict, err := client.CreateSnapshot(keyed("create"), &milvuspb.CreateSnapshotRequest{CollectionName: name, Name: "other"})
	s.Require().ErrorIs(merr.CheckRPCCall(conflict, err), merr.ErrParameterInvalid)
	// A reconnect changes the default DB, but the explicit target is
	// unchanged. A second truncate here would delete the ten new rows.
	cut, err := client.TruncateCollection(metadata.AppendToOutgoingContext(keyed("cut"), util.HeaderDBName, dbName), truncate)
	s.Require().NoError(merr.CheckRPCCall(cut, err))
	s.Require().Eventually(func() bool {
		stats, err := client.GetCollectionStatistics(ctx, &milvuspb.GetCollectionStatisticsRequest{CollectionName: data})
		if merr.CheckRPCCall(stats, err) != nil {
			return false
		}
		for _, stat := range stats.GetStats() {
			if stat.GetKey() == "row_count" {
				return stat.GetValue() == "10"
			}
		}
		return false
	}, 20*time.Second, 200*time.Millisecond, "retry must preserve rows inserted after the original cut")
}
