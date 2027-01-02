package helper

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/go_client/base"
	"github.com/milvus-io/milvus/tests/go_client/common"
)

var (
	addr                = flag.String("addr", "http://localhost:19530", "server host and port")
	uri                 = flag.String("uri", "", "Milvus server URI; overrides addr when set")
	user                = flag.String("user", "root", "user")
	password            = flag.String("password", "Milvus", "password")
	token               = flag.String("token", "", "API key or username:password token")
	logLevel            = flag.String("log.level", "info", "log level for test")
	teiEndpoint         = flag.String("tei_endpoint", "http://text-embeddings-service.milvus-ci.svc.cluster.local:80", "TEI service endpoint for text embedding tests")
	teiRerankerEndpoint = flag.String("tei_reranker_uri", "http://text-rerank-service.milvus-ci.svc.cluster.local:80", "TEI reranker service endpoint")
	teiModelDim         = flag.Int("tei_model_dim", 768, "Vector dimension for text embedding model")
	defaultClientConfig *client.ClientConfig
)

func setDefaultClientConfig(cfg *client.ClientConfig) {
	defaultClientConfig = cfg
}

func GetDefaultClientConfig() *client.ClientConfig {
	newCfg := cloneClientConfig(defaultClientConfig)
	return &newCfg
}

func GetAddr() string {
	return GetURI()
}

func GetURI() string {
	if strings.TrimSpace(*uri) != "" {
		return *uri
	}
	return *addr
}

func GetUser() string {
	return *user
}

func GetPassword() string {
	return *password
}

func GetToken() string {
	return *token
}

// URIFromTestArgs returns the URI flag when present and otherwise falls back to addr.
// It is used before flag.Parse by TestMain dependency setup.
func URIFromTestArgs(args []string) string {
	var addrValue, uriValue string
	for i, arg := range args {
		name, value, hasValue := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if name != "addr" && name != "uri" {
			continue
		}
		if !hasValue && i+1 < len(args) {
			value = args[i+1]
		}
		if name == "uri" {
			uriValue = value
		} else {
			addrValue = value
		}
	}
	if strings.TrimSpace(uriValue) != "" {
		return uriValue
	}
	return addrValue
}

func cloneClientConfig(cfg *client.ClientConfig) client.ClientConfig {
	newCfg := *cfg
	newCfg.DialOptions = append([]grpc.DialOption(nil), cfg.DialOptions...)
	return newCfg
}

func newDefaultClientConfig() *client.ClientConfig {
	return &client.ClientConfig{
		Address:  GetURI(),
		Username: GetUser(),
		Password: GetPassword(),
		APIKey:   GetToken(),
	}
}

func inheritDefaultConnectionConfig(cfg *client.ClientConfig) *client.ClientConfig {
	newCfg := cloneClientConfig(cfg)
	defaultCfg := GetDefaultClientConfig()
	if newCfg.Address == "" {
		newCfg.Address = defaultCfg.Address
	}
	if newCfg.APIKey != "" {
		return &newCfg
	}

	usesDefaultCredentials := newCfg.Username == defaultCfg.Username && newCfg.Password == defaultCfg.Password
	if newCfg.Username == "" && newCfg.Password == "" {
		newCfg.Username = defaultCfg.Username
		newCfg.Password = defaultCfg.Password
		usesDefaultCredentials = true
	}
	if usesDefaultCredentials {
		newCfg.APIKey = defaultCfg.APIKey
	}
	return &newCfg
}

func GetTEIEndpoint() string {
	return *teiEndpoint
}

func GetTEIRerankerEndpoint() string {
	return *teiRerankerEndpoint
}

func GetTEIModelDim() int {
	return *teiModelDim
}

func parseLogConfig() {
	mlog.Info(context.TODO(), "Parser Log Level", mlog.String("logLevel", *logLevel))
	switch *logLevel {
	case "debug", "DEBUG", "Debug":
		mlog.SetLevel(mlog.DebugLevel)
	case "info", "INFO", "Info":
		mlog.SetLevel(mlog.InfoLevel)
	case "warn", "WARN", "Warn":
		mlog.SetLevel(mlog.WarnLevel)
	case "error", "ERROR", "Error":
		mlog.SetLevel(mlog.ErrorLevel)
	default:
		mlog.SetLevel(mlog.InfoLevel)
	}
}

func setup() {
	mlog.Info(context.TODO(), "Start to setup all......")
	flag.Parse()
	parseLogConfig()
	mlog.Info(context.TODO(), "Parser Milvus address", mlog.String("address", GetURI()))

	// set default milvus client config
	setDefaultClientConfig(newDefaultClientConfig())
}

// Teardown teardown
func teardown() {
	mlog.Info(context.TODO(), "Start to tear down all.....")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*common.DefaultTimeout)
	defer cancel()
	mc, err := base.NewMilvusClient(ctx, GetDefaultClientConfig())
	if err != nil {
		mlog.Error(context.TODO(), "teardown failed to connect milvus with error", mlog.Err(err))
		return
	}
	defer mc.Close(ctx)

	// clear dbs
	dbs, _ := mc.ListDatabase(ctx, client.NewListDatabaseOption())
	for _, db := range dbs {
		if db != common.DefaultDb {
			_ = mc.UseDatabase(ctx, client.NewUseDatabaseOption(db))
			collections, _ := mc.ListCollections(ctx, client.NewListCollectionOption())
			for _, coll := range collections {
				_ = mc.DropCollection(ctx, client.NewDropCollectionOption(coll))
			}
			_ = mc.DropDatabase(ctx, client.NewDropDatabaseOption(db))
		}
	}
}

// managementBaseURL uses an explicit endpoint for isolated local clusters, or
// derives the standard management port from the configured Milvus address.
func managementBaseURL() string {
	if endpoint := strings.TrimSpace(os.Getenv("MILVUS_MANAGEMENT_URL")); endpoint != "" {
		return strings.TrimRight(endpoint, "/")
	}
	host := ""
	rawAddr := strings.TrimSpace(GetURI())
	if rawAddr != "" {
		parseAddr := rawAddr
		if !strings.Contains(rawAddr, "://") {
			parseAddr = "http://" + rawAddr
		}
		if u, err := url.Parse(parseAddr); err == nil {
			host = u.Hostname()
		}
	}
	if host == "" {
		host = "localhost"
	}
	return fmt.Sprintf("http://%s", net.JoinHostPort(host, "9091"))
}

// AlterServerConfig changes a Milvus server config via the management HTTP API.
// It returns the previous value so the caller can restore it.
// If the management API is unreachable, it returns ("", error).
func AlterServerConfig(key, value string) (string, error) {
	// Get current value first
	prev, _ := GetServerConfig(key)
	if err := writeServerConfig(key, &value); err != nil {
		return "", err
	}
	mlog.Info(context.TODO(), "AlterServerConfig", mlog.String("key", key), mlog.String("value", value), mlog.String("prev", prev))
	return prev, nil
}

// OverrideServerConfig restores the original etcd override when the test ends.
// A nil value deletes the override so file and environment changes remain visible.
func OverrideServerConfig(t *testing.T, key, value string) error {
	t.Helper()
	prev, err := readServerConfig(key)
	if err != nil {
		return err
	}
	var restore *string
	switch {
	case prev.Error == "key not found", prev.Error == key+": key not found":
		// Registered key without a configured value.
	case prev.Error != "":
		return merr.WrapErrServiceInternalMsg("get config %q failed: %s", key, prev.Error)
	case prev.Source == "EtcdSource":
		restore = &prev.Value
	case prev.Source == "FileSource", prev.Source == "EnvironmentSource":
		// No etcd override to restore.
	default:
		return merr.WrapErrServiceInternalMsg("unknown config source %q for %q", prev.Source, key)
	}
	// The server can commit the write and then fail to refresh its local view.
	// Register cleanup before the POST so that case also restores the key.
	t.Cleanup(func() {
		if err := writeServerConfig(key, restore); err != nil {
			t.Errorf("restore server config %q: %v", key, err)
		}
	})
	return writeServerConfig(key, &value)
}

func writeServerConfig(key string, value *string) error {
	body, err := json.Marshal(struct {
		Key   string  `json:"key"`
		Value *string `json:"value,omitempty"`
	}{key, value})
	if err != nil {
		return err
	}
	httpClient := &http.Client{Timeout: 10 * time.Second}
	resp, err := httpClient.Post(managementBaseURL()+"/management/config/alter",
		"application/json", bytes.NewReader(body))
	if err != nil {
		return merr.Wrap(err, "management API unreachable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return merr.WrapErrServiceInternalMsg("alter config failed (HTTP %d): %s", resp.StatusCode, string(respBody))
	}
	return nil
}

// GetServerConfig reads a config value from the management API.
func GetServerConfig(key string) (string, error) {
	config, err := readServerConfig(key)
	if err != nil {
		return "", err
	}
	if config.Error != "" {
		return "", merr.WrapErrServiceInternalMsg("get config %q failed: %s", key, config.Error)
	}
	return config.Value, nil
}

type serverConfig struct {
	Key    string `json:"key"`
	Value  string `json:"value"`
	Source string `json:"source"`
	Error  string `json:"error"`
}

func readServerConfig(key string) (serverConfig, error) {
	httpClient := &http.Client{Timeout: 10 * time.Second}
	resp, err := httpClient.Get(managementBaseURL() + "/management/config/get?keys=" + url.QueryEscape(key))
	if err != nil {
		return serverConfig{}, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return serverConfig{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return serverConfig{}, merr.WrapErrServiceInternalMsg("get config failed (HTTP %d): %s", resp.StatusCode, string(respBody))
	}
	var result struct {
		Configs []serverConfig `json:"configs"`
	}
	if err := json.Unmarshal(respBody, &result); err != nil {
		return serverConfig{}, merr.Wrap(err, "decode config response")
	}
	if len(result.Configs) != 1 || result.Configs[0].Key != key {
		return serverConfig{}, merr.WrapErrServiceInternalMsg("config %q not found", key)
	}
	return result.Configs[0], nil
}

func RunTests(m *testing.M) int {
	setup()
	code := m.Run()
	if code != 0 {
		mlog.Error(context.TODO(), "Tests failed and exited", mlog.Int("code", code))
	}
	teardown()
	return code
}
