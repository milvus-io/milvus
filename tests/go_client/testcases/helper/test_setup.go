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

// mixcoordFallbackURL derives the standard Helm MixCoord management endpoint
// from a Proxy management URL (e.g. http://<release>-milvus.<ns>:9091 ->
// http://<release>-milvus-mixcoord.<ns>:9091).
func mixcoordFallbackURL(baseURL string) (string, bool) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return "", false
	}
	host := u.Hostname()
	if host == "" || strings.EqualFold(host, "localhost") || net.ParseIP(host) != nil {
		return "", false
	}
	service, domain, hasDomain := strings.Cut(host, ".")
	if service == "" || strings.HasSuffix(service, "-mixcoord") {
		return "", false
	}
	fallbackHost := service + "-mixcoord"
	if hasDomain {
		fallbackHost += "." + domain
	}
	if port := u.Port(); port != "" {
		u.Host = net.JoinHostPort(fallbackHost, port)
	} else {
		u.Host = fallbackHost
	}
	return u.String(), true
}

func executeManagementRequest(httpClient *http.Client, baseURL string, buildReq func(baseURL string) (*http.Request, error)) (int, []byte, error) {
	req, err := buildReq(baseURL)
	if err != nil {
		return 0, nil, err
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, respBody, nil
}

// doManagementRequest sends a management config HTTP request and, when
// MILVUS_MANAGEMENT_URL is unset and the Proxy endpoint returns HTTP 404
// (distributed mode), retries against the sibling MixCoord management service.
func doManagementRequest(httpClient *http.Client, buildReq func(baseURL string) (*http.Request, error)) (int, []byte, error) {
	baseURL := managementBaseURL()
	statusCode, respBody, err := executeManagementRequest(httpClient, baseURL, buildReq)
	if err != nil || statusCode != http.StatusNotFound || strings.TrimSpace(os.Getenv("MILVUS_MANAGEMENT_URL")) != "" {
		return statusCode, respBody, err
	}
	fallbackURL, ok := mixcoordFallbackURL(baseURL)
	if !ok {
		return statusCode, respBody, nil
	}
	fallbackStatus, fallbackBody, fallbackErr := executeManagementRequest(httpClient, fallbackURL, buildReq)
	if fallbackErr != nil {
		mlog.Warn(context.TODO(), "mixcoord management fallback failed",
			mlog.String("primaryURL", baseURL),
			mlog.String("fallbackURL", fallbackURL),
			mlog.Err(fallbackErr))
		return statusCode, respBody, nil
	}
	return fallbackStatus, fallbackBody, nil
}

// AlterServerConfig changes a Milvus server config via the management HTTP API.
// It returns the previous value so the caller can restore it.
// If the management API is unreachable, it returns ("", error).
func AlterServerConfig(key, value string) (string, error) {
	// Get current value first
	prev, _ := GetServerConfig(key)

	body, _ := json.Marshal(map[string]string{"key": key, "value": value})
	httpClient := &http.Client{Timeout: 10 * time.Second}
	statusCode, respBody, err := doManagementRequest(httpClient, func(baseURL string) (*http.Request, error) {
		req, err := http.NewRequest(http.MethodPost, baseURL+"/management/config/alter", bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		return req, nil
	})
	if err != nil {
		return "", fmt.Errorf("management API unreachable: %w", err)
	}
	if statusCode != http.StatusOK {
		return "", fmt.Errorf("alter config failed (HTTP %d): %s", statusCode, string(respBody))
	}
	mlog.Info(context.TODO(), "AlterServerConfig", mlog.String("key", key), mlog.String("value", value), mlog.String("prev", prev))
	return prev, nil
}

// GetServerConfig reads a config value from the management API.
func GetServerConfig(key string) (string, error) {
	httpClient := &http.Client{Timeout: 10 * time.Second}
	statusCode, respBody, err := doManagementRequest(httpClient, func(baseURL string) (*http.Request, error) {
		return http.NewRequest(http.MethodGet, baseURL+"/management/config/get?keys="+url.QueryEscape(key), nil)
	})
	if err != nil {
		return "", err
	}
	if statusCode != http.StatusOK {
		return "", fmt.Errorf("get config failed (HTTP %d): %s", statusCode, string(respBody))
	}
	var result struct {
		Configs []struct {
			Key   string `json:"key"`
			Value string `json:"value"`
			Error string `json:"error"`
		} `json:"configs"`
	}
	if err := json.Unmarshal(respBody, &result); err != nil {
		return "", fmt.Errorf("decode config response: %w", err)
	}
	if len(result.Configs) == 0 {
		return "", fmt.Errorf("config %q not found", key)
	}
	if result.Configs[0].Error != "" {
		return "", fmt.Errorf("get config %q failed: %s", key, result.Configs[0].Error)
	}
	return result.Configs[0].Value, nil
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
