package msgstream

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	pcommon "github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mq/common"
	kafkaid "github.com/milvus-io/milvus/pkg/v3/mq/msgstream/mqwrapper/kafka"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPulsarHealthCheck(t *testing.T) {
	paramtable.Init()
	mux := http.NewServeMux()
	mux.HandleFunc("/admin/v2/brokers/health", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "ok") })
	mux.HandleFunc("/admin/v2/clusters", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, `["cluster"]`) })
	mux.HandleFunc("/admin/v2/brokers/cluster", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, `["broker"]`) })
	srv := httptest.NewServer(mux)
	defer srv.Close()
	addr := &paramtable.Get().PulsarCfg.WebAddress
	prev := addr.SwapTempValue(srv.URL)
	defer addr.SwapTempValue(prev)
	status := &pcommon.MQClusterStatus{}
	PulsarHealthCheck(status)
	require.True(t, status.Health, status.Reason)
	require.Equal(t, []pcommon.EPHealth{{EP: "broker", Health: true}}, status.Members)
}

func TestPulsarHealthFailures(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().PulsarCfg
	t.Run("invalid TLS credentials", func(t *testing.T) {
		oldPlugin := cfg.AuthPlugin.SwapTempValue("tls")
		defer cfg.AuthPlugin.SwapTempValue(oldPlugin)
		oldParams := cfg.AuthParams.SwapTempValue("invalid")
		defer cfg.AuthParams.SwapTempValue(oldParams)
		status := &pcommon.MQClusterStatus{}
		PulsarHealthCheck(status)
		require.False(t, status.Health)
		require.Contains(t, status.Reason, "establish client connection failed")
	})
	for _, tc := range []struct {
		path, body, reason string
	}{
		{"/admin/v2/brokers/health", "unhealthy", "health check failed"},
		{"/admin/v2/clusters", "invalid", "failed to list Pulsar cluster"},
		{"/admin/v2/clusters", "[]", "not found Pulsar available cluster"},
		{"/admin/v2/brokers/cluster", "invalid", "failed to list Pulsar brokers"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case tc.path:
					fmt.Fprint(w, tc.body)
				case "/admin/v2/brokers/health":
					fmt.Fprint(w, "ok")
				case "/admin/v2/clusters":
					fmt.Fprint(w, `["cluster"]`)
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			prev := cfg.WebAddress.SwapTempValue(srv.URL)
			defer cfg.WebAddress.SwapTempValue(prev)
			status := &pcommon.MQClusterStatus{}
			PulsarHealthCheck(status)
			require.False(t, status.Health)
			require.Contains(t, status.Reason, tc.reason)
		})
	}
}

func TestKafkaHealthCheck(t *testing.T) {
	paramtable.Init()
	status := &pcommon.MQClusterStatus{}
	metadata := &kafka.Metadata{Brokers: []kafka.BrokerMetadata{{Host: "broker"}}}
	patch := mockey.Mock((*kafka.Producer).GetMetadata).Return(metadata, nil).Build()
	defer patch.UnPatch()
	KafkaHealthCheck(status)
	require.True(t, status.Health, status.Reason)
	require.Equal(t, []pcommon.EPHealth{{EP: "broker", Health: true}}, status.Members)
}

func TestKafkaHealthFailures(t *testing.T) {
	paramtable.Init()
	t.Run("invalid producer configuration", func(t *testing.T) {
		protocol := &paramtable.Get().KafkaCfg.SecurityProtocol
		old := protocol.SwapTempValue("invalid-protocol")
		defer protocol.SwapTempValue(old)
		status := &pcommon.MQClusterStatus{}
		KafkaHealthCheck(status)
		require.False(t, status.Health)
		require.Contains(t, status.Reason, "failed to create Kafka producer")
	})
	for _, tc := range []struct {
		metadata *kafka.Metadata
		err      error
		reason   string
	}{
		{nil, context.DeadlineExceeded, "failed to retrieve Kafka metadata"},
		{&kafka.Metadata{}, nil, "no Kafka brokers found"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			patch := mockey.Mock((*kafka.Producer).GetMetadata).Return(tc.metadata, tc.err).Build()
			defer patch.UnPatch()
			status := &pcommon.MQClusterStatus{}
			KafkaHealthCheck(status)
			require.False(t, status.Health)
			require.Contains(t, status.Reason, tc.reason)
		})
	}
}

func TestKafkaHealthConfig(t *testing.T) {
	cfg := &paramtable.Get().KafkaCfg
	for item, value := range map[*paramtable.ParamItem]string{&cfg.SecurityProtocol: "sasl_ssl", &cfg.SaslUsername: "user", &cfg.SaslPassword: "test", &cfg.SaslMechanisms: "PLAIN", &cfg.QueuedMessagesKbytes: "1024", &cfg.KafkaUseSSL: "true", &cfg.KafkaTLSKeyPassword: "test"} {
		old := item.SwapTempValue(value)
		t.Cleanup(func() { item.SwapTempValue(old) })
	}
	config := kafkaHealthConfig(cfg)
	require.Equal(t, "user", config["sasl.username"])
	require.Equal(t, "sasl_ssl", config["security.protocol"])
	require.Equal(t, "test", config["ssl.key.password"])
	require.Equal(t, "1024", config["queued.max.messages.kbytes"])
	cfg.SaslUsername.SwapTempValue("")
	require.Panics(t, func() { kafkaHealthConfig(cfg) })
}

type tickRecord struct{ payload []byte }

func (r tickRecord) Topic() string                 { return "ns/channel" }
func (r tickRecord) Properties() map[string]string { return nil }
func (r tickRecord) Payload() []byte               { return r.payload }
func (r tickRecord) ID() common.MessageID          { return kafkaid.NewKafkaID(17) }

func TestGetTsMsgFromConsumerMsg(t *testing.T) {
	body, err := proto.Marshal(&msgpb.TimeTickMsg{Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_TimeTick, Timestamp: 23}})
	require.NoError(t, err)
	dispatcher := (&ProtoUDFactory{}).NewUnmarshalDispatcher()
	msg, err := GetTsMsgFromConsumerMsg(dispatcher, tickRecord{body})
	require.NoError(t, err)
	require.Equal(t, "channel", msg.Position().ChannelName)
	require.Equal(t, kafkaid.NewKafkaID(17).Serialize(), msg.Position().MsgID)
	require.EqualValues(t, 23, msg.BeginTs())
	_, err = GetTsMsgFromConsumerMsg(dispatcher, tickRecord{})
	require.Error(t, err)
	_, err = GetTsMsgFromConsumerMsg(&ProtoUnmarshalDispatcher{}, tickRecord{body})
	require.Error(t, err)
}
