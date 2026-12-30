// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package paramtable

import (
	"context"
	"encoding/json"
	"net"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
)

const (
	defaultEtcdLogLevel       = "info"
	defaultEtcdLogPath        = "stdout"
	KafkaProducerConfigPrefix = "kafka.producer."
	KafkaConsumerConfigPrefix = "kafka.consumer."

	// minWALMessageSize is the smallest supported per-record WAL message-size
	// limit. Smaller limits do not leave enough useful payload capacity after
	// reserving the streaming headers, properties, encryption expansion, and
	// broker envelope, so bounded WAL backends clamp their configured limit to
	// 256 KiB.
	minWALMessageSize = 256 * 1024

	// MinWALRecordBudget leaves space for the framed payload after the reserve.
	MinWALRecordBudget = 16 * 1024

	// defaultPulsarMessageReserveSize covers record metadata and broker framing.
	defaultPulsarMessageReserveSize = 64 * 1024

	// minPulsarMessageReserveSize covers fixed properties and the broker envelope.
	minPulsarMessageReserveSize = 8 * 1024

	defaultLocalStoragePath = "/var/lib/milvus/data"
)

func walMessageSizeFormatter(key string, defaultSize int) func(string) string {
	return func(value string) string {
		messageSize, err := strconv.ParseInt(value, 10, 32)
		if err != nil {
			mlog.Warn(context.TODO(), "WAL message size must be a 32-bit integer, using default",
				mlog.String("key", key),
				mlog.String("configured", value),
				mlog.Int("default", defaultSize))
			return strconv.Itoa(defaultSize)
		}
		if messageSize < minWALMessageSize {
			mlog.Warn(context.TODO(), "WAL message size is below the supported minimum, clamping",
				mlog.String("key", key),
				mlog.Int64("configured", messageSize),
				mlog.Int("minimum", minWALMessageSize))
			return strconv.Itoa(minWALMessageSize)
		}
		return value
	}
}

// ServiceParam is used to quickly and easily access all basic service configurations.
type ServiceParam struct {
	TLSAllowedPath  ParamItem `refreshable:"false"`
	LocalStorageCfg LocalStorageConfig
	MetaStoreCfg    MetaStoreConfig
	EtcdCfg         EtcdConfig
	TiKVCfg         TiKVConfig
	MQCfg           MQConfig
	WoodpeckerCfg   WoodpeckerConfig
	PulsarCfg       PulsarConfig
	KafkaCfg        KafkaConfig
	RocksmqCfg      RocksmqConfig
	MinioCfg        MinioConfig
	ProfileCfg      ProfileConfig
}

func (p *ServiceParam) init(bt *BaseTable) {
	p.LocalStorageCfg.Init(bt)
	localStoragePath := p.LocalStorageCfg.Path.GetValue()
	p.TLSAllowedPath = ParamItem{
		Key:          "tls.allowedPath",
		Version:      "2.6.0",
		DefaultValue: "",
		Forbidden:    true,
		Export:       true,
		Doc:          "Admission base for request-selected TLS files, used by the gRPC tokenizer. Empty uses localStorage.path/tls. Existing schemas retain their paths. Keep separate from dictionary and file-resource directories. Restart required.",
		Formatter: func(value string) string {
			if value == "" {
				value = filepath.Join(localStoragePath, "tls")
			}
			if !filepath.IsAbs(value) || filepath.Clean(value) == "/" {
				panic(merr.WrapErrParameterInvalidMsg("tls.allowedPath must be an absolute non-root directory"))
			}
			return filepath.Clean(value)
		},
	}
	p.TLSAllowedPath.Init(bt.mgr)
	p.MetaStoreCfg.Init(bt)
	p.EtcdCfg.Init(bt)
	p.TiKVCfg.Init(bt)
	p.MQCfg.Init(bt)
	p.WoodpeckerCfg.Init(bt)
	p.PulsarCfg.Init(bt)
	p.KafkaCfg.Init(bt)
	p.RocksmqCfg.Init(bt)
	p.MinioCfg.Init(bt)
	p.ProfileCfg.init(bt, &p.LocalStorageCfg)
}

func (p *ServiceParam) RocksmqEnable() bool {
	return p.RocksmqCfg.Path.GetValue() != ""
}

// WALMaxMessageSize reports the effective per-record limit used by WAL
// chunking. Pulsar, Kafka, and Woodpecker configuration is normalized to at
// least 256 KiB by the corresponding ParamItem formatter. External Pulsar
// broker/proxy and Kafka broker/topic limits must support the same limit
// because local normalization cannot raise their caps. RocksMQ has neither a
// hard per-entry cap nor a configured chunk threshold (and neither do
// unrecognized names), so 0 is returned there. This is the single place a WAL
// name maps to its chunking limit.
func (p *ServiceParam) WALMaxMessageSize(walName string) int {
	switch walName {
	case "kafka":
		return p.KafkaCfg.ProducerMessageMaxBytes.GetAsInt()
	case "woodpecker":
		return p.WoodpeckerCfg.MaxMessageSize.GetAsInt()
	case "pulsar":
		return p.PulsarCfg.MaxMessageSize.GetAsInt()
	default:
		return 0
	}
}

func (p *ServiceParam) PulsarEnable() bool {
	return p.PulsarCfg.Address.GetValue() != ""
}

func (p *ServiceParam) KafkaEnable() bool {
	return p.KafkaCfg.Address.GetValue() != ""
}

func (p *ServiceParam) WoodpeckerEnable() bool {
	return p.WoodpeckerCfg.MetaPrefix.GetValue() != ""
}

// /////////////////////////////////////////////////////////////////////////////
// --- etcd ---
type EtcdConfig struct {
	// --- ETCD ---
	Endpoints            ParamItem          `refreshable:"false"`
	RootPath             ParamItem          `refreshable:"false"`
	MetaSubPath          ParamItem          `refreshable:"false"`
	KvSubPath            ParamItem          `refreshable:"false"`
	MetaRootPath         CompositeParamItem `refreshable:"false"`
	KvRootPath           CompositeParamItem `refreshable:"false"`
	EtcdLogLevel         ParamItem          `refreshable:"false"`
	EtcdLogPath          ParamItem          `refreshable:"false"`
	EtcdUseSSL           ParamItem          `refreshable:"false"`
	EtcdTLSCert          ParamItem          `refreshable:"false"`
	EtcdTLSKey           ParamItem          `refreshable:"false"`
	EtcdTLSCACert        ParamItem          `refreshable:"false"`
	EtcdTLSMinVersion    ParamItem          `refreshable:"false"`
	RequestTimeout       ParamItem          `refreshable:"false"`
	DialTimeout          ParamItem          `refreshable:"false"`
	DialKeepAliveTime    ParamItem          `refreshable:"false"`
	DialKeepAliveTimeout ParamItem          `refreshable:"false"`

	// --- Embed ETCD ---
	UseEmbedEtcd ParamItem `refreshable:"false"`
	ConfigPath   ParamItem `refreshable:"false"`
	DataDir      ParamItem `refreshable:"false"`

	// --- ETCD Authentication ---
	EtcdEnableAuth   ParamItem `refreshable:"false"`
	EtcdAuthUserName ParamItem `refreshable:"false"`
	EtcdAuthPassword ParamItem `refreshable:"false"`
}

func (p *EtcdConfig) Init(base *BaseTable) {
	p.Endpoints = ParamItem{
		Key:          "etcd.endpoints",
		Version:      "2.0.0",
		DefaultValue: "localhost:2379",
		PanicIfEmpty: true,
		Doc: `Endpoints used to access etcd service. You can change this parameter as the endpoints of your own etcd cluster.
Environment variable: ETCD_ENDPOINTS
etcd preferentially acquires valid address from environment variable ETCD_ENDPOINTS when Milvus is started.`,
		Export:      true,
		Sensitivity: Sensitive,
	}
	p.Endpoints.Init(base.mgr)

	p.UseEmbedEtcd = ParamItem{
		Key:          "etcd.use.embed",
		DefaultValue: "false",
		Version:      "2.1.0",
		Doc:          "Whether to enable embedded Etcd (an in-process EtcdServer).",
		Export:       true,
	}
	p.UseEmbedEtcd.Init(base.mgr)

	if p.UseEmbedEtcd.GetAsBool() && (os.Getenv(metricsinfo.DeployModeEnvKey) != metricsinfo.StandaloneDeployMode) {
		panic("embedded etcd can not be used under distributed mode")
	}

	p.ConfigPath = ParamItem{
		Key:     "etcd.config.path",
		Version: "2.1.0",
		Export:  false,
	}
	p.ConfigPath.Init(base.mgr)

	p.DataDir = ParamItem{
		Key:          "etcd.data.dir",
		DefaultValue: "default.etcd",
		Version:      "2.1.0",
		Doc:          `Embedded Etcd only. please adjust in embedded Milvus: /tmp/milvus/etcdData/`,
		Export:       true,
	}
	p.DataDir.Init(base.mgr)

	p.RootPath = ParamItem{
		Key:          "etcd.rootPath",
		Version:      "2.0.0",
		DefaultValue: "by-dev",
		PanicIfEmpty: true,
		Doc: `Root prefix of the key to where Milvus stores data in etcd.
It is recommended to change this parameter before starting Milvus for the first time.
To share an etcd instance among multiple Milvus instances, consider changing this to a different value for each Milvus instance before you start them.
Set an easy-to-identify root path for Milvus if etcd service already exists.
Changing this for an already running Milvus instance may result in failures to read legacy data.`,
		Export:      true,
		Sensitivity: Sensitive,
	}
	p.RootPath.Init(base.mgr)

	p.MetaSubPath = ParamItem{
		Key:          "etcd.metaSubPath",
		Version:      "2.0.0",
		DefaultValue: "meta",
		PanicIfEmpty: true,
		Doc: `Sub-prefix of the key to where Milvus stores metadata-related information in etcd.
Caution: Changing this parameter after using Milvus for a period of time will affect your access to old data.
It is recommended to change this parameter before starting Milvus for the first time.`,
		Export: true,
	}
	p.MetaSubPath.Init(base.mgr)

	p.MetaRootPath = CompositeParamItem{
		Items: []*ParamItem{&p.RootPath, &p.MetaSubPath},
		Format: func(kvs map[string]string) string {
			return path.Join(kvs[p.RootPath.Key], kvs[p.MetaSubPath.Key])
		},
	}

	p.KvSubPath = ParamItem{
		Key:          "etcd.kvSubPath",
		Version:      "2.0.0",
		DefaultValue: "kv",
		PanicIfEmpty: true,
		Doc: `Sub-prefix of the key to where Milvus stores timestamps in etcd.
Caution: Changing this parameter after using Milvus for a period of time will affect your access to old data.
It is recommended not to change this parameter if there is no specific reason.`,
		Export: true,
	}
	p.KvSubPath.Init(base.mgr)

	p.KvRootPath = CompositeParamItem{
		Items: []*ParamItem{&p.RootPath, &p.KvSubPath},
		Format: func(kvs map[string]string) string {
			return path.Join(kvs[p.RootPath.Key], kvs[p.KvSubPath.Key])
		},
	}

	p.EtcdLogLevel = ParamItem{
		Key:          "etcd.log.level",
		DefaultValue: defaultEtcdLogLevel,
		Version:      "2.0.0",
		Doc:          "Only supports debug, info, warn, error, panic, or fatal. Default 'info'.",
		Export:       true,
	}
	p.EtcdLogLevel.Init(base.mgr)

	p.EtcdLogPath = ParamItem{
		Key:          "etcd.log.path",
		DefaultValue: defaultEtcdLogPath,
		Version:      "2.0.0",
		Doc: `path is one of:
 - "default" as os.Stderr,
 - "stderr" as os.Stderr,
 - "stdout" as os.Stdout,
 - file path to append server logs to.
please adjust in embedded Milvus: /tmp/milvus/logs/etcd.log`,
		Export: true,
	}
	p.EtcdLogPath.Init(base.mgr)

	p.EtcdUseSSL = ParamItem{
		Key:          "etcd.ssl.enabled",
		Sensitivity:  Sensitive,
		DefaultValue: "false",
		Version:      "2.0.0",
		Doc:          "Whether to support ETCD secure connection mode",
		Export:       true,
	}
	p.EtcdUseSSL.Init(base.mgr)

	p.EtcdTLSCert = ParamItem{
		Key:         "etcd.ssl.tlsCert",
		Sensitivity: Sensitive,
		Version:     "2.0.0",
		Doc:         "path to your cert file",
		Export:      true,
	}
	p.EtcdTLSCert.Init(base.mgr)

	p.EtcdTLSKey = ParamItem{
		Key:         "etcd.ssl.tlsKey",
		Sensitivity: Sensitive,
		Version:     "2.0.0",
		Doc:         "path to your key file",
		Export:      true,
	}
	p.EtcdTLSKey.Init(base.mgr)

	p.EtcdTLSCACert = ParamItem{
		Key:         "etcd.ssl.tlsCACert",
		Sensitivity: Sensitive,
		Version:     "2.0.0",
		Doc:         "path to your CACert file",
		Export:      true,
	}
	p.EtcdTLSCACert.Init(base.mgr)

	p.EtcdTLSMinVersion = ParamItem{
		Key:          "etcd.ssl.tlsMinVersion",
		Sensitivity:  Sensitive,
		DefaultValue: "1.3",
		Version:      "2.0.0",
		Doc: `TLS min version
Optional values: 1.0, 1.1, 1.2, 1.3。
We recommend using version 1.2 and above.`,
		Export: true,
	}
	p.EtcdTLSMinVersion.Init(base.mgr)

	p.RequestTimeout = ParamItem{
		Key:          "etcd.requestTimeout",
		DefaultValue: "10000",
		Version:      "2.3.4",
		Doc:          `Etcd operation timeout in milliseconds`,
		Export:       true,
	}
	p.RequestTimeout.Init(base.mgr)

	p.DialTimeout = ParamItem{
		Key:          "etcd.dialTimeout",
		DefaultValue: "5000",
		Version:      "2.6.12",
		Doc:          `Timeout in milliseconds for establishing the initial connection to etcd endpoints. Increase it for environments where transient network delays are expected during node scale-out.`,
		Export:       true,
	}
	p.DialTimeout.Init(base.mgr)

	p.DialKeepAliveTime = ParamItem{
		Key:          "etcd.dialKeepAliveTime",
		DefaultValue: "3000",
		Version:      "2.6.6",
		Doc:          `Interval in milliseconds for gRPC dial keepalive pings sent to etcd endpoints.`,
		Export:       true,
	}
	p.DialKeepAliveTime.Init(base.mgr)

	p.DialKeepAliveTimeout = ParamItem{
		Key:          "etcd.dialKeepAliveTimeout",
		DefaultValue: "2000",
		Version:      "2.6.6",
		Doc:          `Timeout in milliseconds waiting for keepalive responses before marking the connection as unhealthy.`,
		Export:       true,
	}
	p.DialKeepAliveTimeout.Init(base.mgr)

	p.EtcdEnableAuth = ParamItem{
		Key:          "etcd.auth.enabled",
		Sensitivity:  Sensitive,
		DefaultValue: "true",
		Version:      "2.3.7",
		Doc:          "Whether to enable authentication",
		Export:       true,
	}
	p.EtcdEnableAuth.Init(base.mgr)

	if p.UseEmbedEtcd.GetAsBool() && p.EtcdEnableAuth.GetAsBool() {
		mlog.Warn(context.TODO(), "embedded etcd does not support auth, disabling etcd auth automatically")
		p.EtcdEnableAuth.SwapTempValue("false")
	}

	p.EtcdAuthUserName = ParamItem{
		Key:          "etcd.auth.userName",
		Version:      "2.3.7",
		DefaultValue: "etcdadmin",
		Doc:          "username for etcd authentication",
		Export:       true,
		Sensitivity:  Sensitive,
	}
	p.EtcdAuthUserName.Init(base.mgr)

	p.EtcdAuthPassword = ParamItem{
		Key:          "etcd.auth.password",
		Version:      "2.3.7",
		DefaultValue: "etcdadmin",
		Doc:          "password for etcd authentication",
		Export:       true,
		Sensitivity:  Sensitive,
	}
	p.EtcdAuthPassword.Init(base.mgr)

	if p.EtcdEnableAuth.GetAsBool() && !p.UseEmbedEtcd.GetAsBool() {
		if p.EtcdAuthUserName.GetValue() == "" || p.EtcdAuthPassword.GetValue() == "" {
			panic("etcd auth is enabled but userName or password is empty. " +
				"Set etcd.auth.userName and etcd.auth.password in milvus.yaml, " +
				"or via environment variables etcd_auth_userName and etcd_auth_password")
		}
	}
}

func (p *EtcdConfig) GetAll() map[string]string {
	return map[string]string{
		"etcd.endpoints":            p.Endpoints.GetValue(),
		"etcd.metaRootPath":         p.MetaRootPath.GetValue(),
		"etcd.ssl.enabled":          p.EtcdUseSSL.GetValue(),
		"etcd.ssl.tlsCert":          p.EtcdTLSCert.GetValue(),
		"etcd.ssl.tlsKey":           p.EtcdTLSKey.GetValue(),
		"etcd.ssl.tlsCACert":        p.EtcdTLSCACert.GetValue(),
		"etcd.ssl.tlsMinVersion":    p.EtcdTLSMinVersion.GetValue(),
		"etcd.requestTimeout":       p.RequestTimeout.GetValue(),
		"etcd.dialTimeout":          p.DialTimeout.GetValue(),
		"etcd.dialKeepAliveTime":    p.DialKeepAliveTime.GetValue(),
		"etcd.dialKeepAliveTimeout": p.DialKeepAliveTimeout.GetValue(),
		"etcd.auth.enabled":         p.EtcdEnableAuth.GetValue(),
		"etcd.auth.userName":        p.EtcdAuthUserName.GetValue(),
		"etcd.auth.password":        p.EtcdAuthPassword.GetValue(),
	}
}

// NewClient opens a client owned by the caller. For remote etcd, ctx bounds the client's lifetime.
func (p *EtcdConfig) NewClient(ctx context.Context) (*clientv3.Client, error) {
	opts := append(p.ClientOptions(), func(cfg *clientv3.Config) { cfg.Context = ctx })
	return etcd.CreateEtcdClient(p.UseEmbedEtcd.GetAsBool(), p.EtcdEnableAuth.GetAsBool(),
		p.EtcdAuthUserName.GetValue(), p.EtcdAuthPassword.GetValue(), p.EtcdUseSSL.GetAsBool(),
		p.Endpoints.GetAsStrings(), p.EtcdTLSCert.GetValue(), p.EtcdTLSKey.GetValue(),
		p.EtcdTLSCACert.GetValue(), p.EtcdTLSMinVersion.GetValue(), opts...)
}

// NewClientAtStartup retries temporary dial and authentication-service failures.
func (p *EtcdConfig) NewClientAtStartup(ctx context.Context) (*clientv3.Client, error) {
	var client *clientv3.Client
	err := etcd.RetryAtStartup(ctx, func() error {
		var err error
		client, err = p.NewClient(ctx)
		return err
	})
	return client, err
}

func (p *EtcdConfig) ClientOptions() []etcd.ClientOption {
	dialTimeout := p.DialTimeout.GetAsDuration(time.Millisecond)
	dialKeepAliveTime := p.DialKeepAliveTime.GetAsDuration(time.Millisecond)
	dialKeepAliveTimeout := p.DialKeepAliveTimeout.GetAsDuration(time.Millisecond)

	var options []etcd.ClientOption
	if dialTimeout > 0 {
		options = append(options, etcd.WithDialTimeout(dialTimeout))
	}
	if dialKeepAliveTime > 0 || dialKeepAliveTimeout > 0 {
		options = append(options, etcd.WithDialKeepAlive(dialKeepAliveTime, dialKeepAliveTimeout))
	}
	return options
}

// /////////////////////////////////////////////////////////////////////////////
// --- tikv ---
type TiKVConfig struct {
	Endpoints        ParamItem          `refreshable:"false"`
	RootPath         ParamItem          `refreshable:"false"`
	MetaSubPath      ParamItem          `refreshable:"false"`
	KvSubPath        ParamItem          `refreshable:"false"`
	MetaRootPath     CompositeParamItem `refreshable:"false"`
	KvRootPath       CompositeParamItem `refreshable:"false"`
	RequestTimeout   ParamItem          `refreshable:"false"`
	SnapshotScanSize ParamItem          `refreshable:"true"`
	TiKVUseSSL       ParamItem          `refreshable:"false"`
	TiKVTLSCert      ParamItem          `refreshable:"false"`
	TiKVTLSKey       ParamItem          `refreshable:"false"`
	TiKVTLSCACert    ParamItem          `refreshable:"false"`
	GCEnabled        ParamItem          `refreshable:"true"`
	GCLifeTime       ParamItem          `refreshable:"true"`
	GCInterval       ParamItem          `refreshable:"true"`
}

func (p *TiKVConfig) Init(base *BaseTable) {
	p.Endpoints = ParamItem{
		Key:          "tikv.endpoints",
		Version:      "2.3.0",
		DefaultValue: "localhost:2389",
		PanicIfEmpty: true,
		Doc:          "Note that the default pd port of tikv is 2379, which conflicts with etcd.",
		Export:       true,
		Sensitivity:  Sensitive,
	}
	p.Endpoints.Init(base.mgr)

	p.RootPath = ParamItem{
		Key:          "tikv.rootPath",
		Version:      "2.3.0",
		DefaultValue: "by-dev",
		PanicIfEmpty: true,
		Doc:          "The root path where data is stored in tikv",
		Export:       true,
		Sensitivity:  Sensitive,
	}
	p.RootPath.Init(base.mgr)

	p.MetaSubPath = ParamItem{
		Key:          "tikv.metaSubPath",
		Version:      "2.3.0",
		DefaultValue: "meta",
		PanicIfEmpty: true,
		Doc:          "metaRootPath = rootPath + '/' + metaSubPath",
		Export:       true,
	}
	p.MetaSubPath.Init(base.mgr)

	p.MetaRootPath = CompositeParamItem{
		Items: []*ParamItem{&p.RootPath, &p.MetaSubPath},
		Format: func(kvs map[string]string) string {
			return path.Join(kvs[p.RootPath.Key], kvs[p.MetaSubPath.Key])
		},
	}

	p.KvSubPath = ParamItem{
		Key:          "tikv.kvSubPath",
		Version:      "2.3.0",
		DefaultValue: "kv",
		PanicIfEmpty: true,
		Doc:          "kvRootPath = rootPath + '/' + kvSubPath",
		Export:       true,
	}
	p.KvSubPath.Init(base.mgr)

	p.KvRootPath = CompositeParamItem{
		Items: []*ParamItem{&p.RootPath, &p.KvSubPath},
		Format: func(kvs map[string]string) string {
			return path.Join(kvs[p.RootPath.Key], kvs[p.KvSubPath.Key])
		},
	}

	p.RequestTimeout = ParamItem{
		Key:          "tikv.requestTimeout",
		Version:      "2.3.0",
		DefaultValue: "10000",
		Doc:          "ms, tikv request timeout",
		Export:       true,
	}
	p.RequestTimeout.Init(base.mgr)

	p.SnapshotScanSize = ParamItem{
		Key:          "tikv.snapshotScanSize",
		Version:      "2.3.0",
		DefaultValue: "256",
		Doc:          "batch size of tikv snapshot scan",
		Export:       true,
	}
	p.SnapshotScanSize.Init(base.mgr)

	p.TiKVUseSSL = ParamItem{
		Key:          "tikv.ssl.enabled",
		Sensitivity:  Sensitive,
		DefaultValue: "false",
		Version:      "2.3.0",
		Doc:          "Whether to support TiKV secure connection mode",
		Export:       true,
	}
	p.TiKVUseSSL.Init(base.mgr)

	p.TiKVTLSCert = ParamItem{
		Key:         "tikv.ssl.tlsCert",
		Sensitivity: Sensitive,
		Version:     "2.3.0",
		Doc:         "path to your cert file",
		Export:      true,
	}
	p.TiKVTLSCert.Init(base.mgr)

	p.TiKVTLSKey = ParamItem{
		Key:         "tikv.ssl.tlsKey",
		Sensitivity: Sensitive,
		Version:     "2.3.0",
		Doc:         "path to your key file",
		Export:      true,
	}
	p.TiKVTLSKey.Init(base.mgr)

	p.TiKVTLSCACert = ParamItem{
		Key:         "tikv.ssl.tlsCACert",
		Sensitivity: Sensitive,
		Version:     "2.3.0",
		Doc:         "path to your CACert file",
		Export:      true,
	}
	p.TiKVTLSCACert.Init(base.mgr)

	p.GCEnabled = ParamItem{
		Key:          "tikv.gc.enabled",
		Version:      "3.0.0",
		DefaultValue: "false",
		Doc: `Whether MixCoord advances the GC safe point of the TiKV cluster, so that TiKV reclaims old versions of metadata keys.
Enable it only on a dedicated TiKV cluster whose garbage collection is managed by Milvus.`,
		Export: true,
	}
	p.GCEnabled.Init(base.mgr)

	p.GCLifeTime = ParamItem{
		Key:          "tikv.gc.lifeTime",
		Version:      "3.0.0",
		DefaultValue: "600",
		Doc:          "seconds, how long TiKV keeps an overwritten or deleted version of a metadata key. A transaction that lasts longer fails.",
		Export:       true,
	}
	p.GCLifeTime.Init(base.mgr)

	p.GCInterval = ParamItem{
		Key:          "tikv.gc.interval",
		Version:      "3.0.0",
		DefaultValue: "600",
		Doc:          "seconds, how often MixCoord advances the TiKV GC safe point",
		Export:       true,
	}
	p.GCInterval.Init(base.mgr)
}

type LocalStorageConfig struct {
	Path ParamItem `refreshable:"false"`
}

func (p *LocalStorageConfig) Init(base *BaseTable) {
	p.Path = ParamItem{
		Key:          "localStorage.path",
		Version:      "2.0.0",
		DefaultValue: defaultLocalStoragePath,
		Doc: `Local path to where vector data are stored during a search or a query to avoid repetitve access to MinIO or S3 service.
Must be an absolute filesystem path. Milvus refuses to start if this value is relative or empty.
Migration of data written using a relative path in older versions is not supported.
Caution: Changing this parameter after using Milvus for a period of time will affect your access to old data.
It is recommended to change this parameter before starting Milvus for the first time.`,
		// Every local storage key is a complete filesystem path that starts
		// with this value, and the loon local filesystem is rooted at "/", so
		// a relative path here would silently depend on the process working
		// directory. Reject it during configuration initialization.
		Formatter: formatLocalStoragePath,
		Forbidden: true,
		Export:    true,
	}
	p.Path.Init(base.mgr)
}

// startupPath is the canonical root shared by all derived storage paths.
// Runtime overrides of other settings cannot move existing local files.
func (p *LocalStorageConfig) startupPath() string {
	return *p.Path.frozenValue.Load()
}

func formatLocalStoragePath(value string) string {
	value = strings.TrimSpace(value)
	if !filepath.IsAbs(value) {
		panic(merr.WrapErrParameterInvalidMsg("localStorage.path must be an absolute filesystem path, got %q", value))
	}
	return filepath.Clean(value)
}

type MetaStoreConfig struct {
	MetaStoreType      ParamItem `refreshable:"false"`
	PaginationSize     ParamItem `refreshable:"true"`
	ReadConcurrency    ParamItem `refreshable:"true"`
	MaxEtcdTxnNum      ParamItem `refreshable:"true"`
	ParallelScanRanges ParamItem `refreshable:"true"`
}

func (p *MetaStoreConfig) Init(base *BaseTable) {
	p.MetaStoreType = ParamItem{
		Key:          "metastore.type",
		Version:      "2.2.0",
		DefaultValue: util.MetaStoreTypeEtcd,
		Doc:          `Default value: etcd, Valid values: [etcd, tikv]`,
		Export:       true,
	}
	p.MetaStoreType.Init(base.mgr)

	p.PaginationSize = ParamItem{
		Key:          "metastore.paginationSize",
		Version:      "2.5.1",
		DefaultValue: "100000",
		Doc:          `limits the number of results to return from metastore.`,
	}
	p.PaginationSize.Init(base.mgr)

	p.ReadConcurrency = ParamItem{
		Key:          "metastore.readConcurrency",
		Version:      "2.5.1",
		DefaultValue: "32",
		Doc:          `read concurrency for fetching metadata from the metastore.`,
	}
	p.ReadConcurrency.Init(base.mgr)

	p.MaxEtcdTxnNum = ParamItem{
		Key:          "metastore.maxEtcdTxnNum",
		Version:      "2.6.3",
		DefaultValue: "64",
		Doc:          `maximum number of operations in a single etcd transaction`,
		Export:       true,
		Formatter: func(value string) string {
			maxTxnNum := getAsInt(value)
			if maxTxnNum < 1 {
				return "64"
			}
			return strconv.Itoa(maxTxnNum)
		},
	}
	p.MaxEtcdTxnNum.Init(base.mgr)

	p.ParallelScanRanges = ParamItem{
		Key:          "metastore.parallelScanRanges",
		Version:      "3.1.0",
		DefaultValue: "8",
		Doc: `Number of parallel etcd ranges for each RootCoord child metadata prefix during recovery.
All ranges and pages of one prefix read the same revision. Set to 1 for the original serial prefix walk. Maximum 64.`,
		Formatter: func(value string) string {
			return strconv.Itoa(min(max(getAsInt(value), 1), 64))
		},
	}
	p.ParallelScanRanges.Init(base.mgr)

	// TODO: The initialization operation of metadata storage is called in the initialization phase of every node.
	// There should be a single initialization operation for meta store, then move the metrics registration to there.
	metrics.RegisterMetaType(p.MetaStoreType.GetValue())
}

// /////////////////////////////////////////////////////////////////////////////
// --- mq ---

// MQConfig represents the configuration settings for the message queue.
type MQConfig struct {
	Type              ParamItem `refreshable:"false"`
	EnablePursuitMode ParamItem `refreshable:"true"`
	PursuitLag        ParamItem `refreshable:"true"`
	PursuitBufferSize ParamItem `refreshable:"true"`
	PursuitBufferTime ParamItem `refreshable:"true"`

	MQBufSize         ParamItem `refreshable:"false"`
	ReceiveBufSize    ParamItem `refreshable:"false"`
	IgnoreBadPosition ParamItem `refreshable:"true"`

	// msgdispatcher
	CheckInterval    ParamItem `refreshable:"false"`
	TargetBufSize    ParamItem `refreshable:"false"`
	MaxTolerantLag   ParamItem `refreshable:"true"`
	MaxPositionTsGap ParamItem `refreshable:"true"`
}

// Init initializes the MQConfig object with a BaseTable.
func (p *MQConfig) Init(base *BaseTable) {
	p.Type = ParamItem{
		Key:          "mq.type",
		Version:      "2.3.0",
		DefaultValue: "default",
		Doc: `Default value: "default"
Valid values: [default, pulsar, kafka, rocksmq, woodpecker]`,
		Export:    true,
		Immutable: true,
	}
	p.Type.Init(base.mgr)

	p.MaxTolerantLag = ParamItem{
		Key:          "mq.dispatcher.maxTolerantLag",
		Version:      "2.4.4",
		DefaultValue: "3",
		Doc:          `Default value: "3", the timeout(in seconds) that target sends msgPack`,
		Export:       true,
	}
	p.MaxTolerantLag.Init(base.mgr)

	p.TargetBufSize = ParamItem{
		Key:          "mq.dispatcher.targetBufSize",
		Version:      "2.4.4",
		DefaultValue: "16",
		Doc:          `the lenth of channel buffer for targe`,
		Export:       true,
	}
	p.TargetBufSize.Init(base.mgr)

	p.CheckInterval = ParamItem{
		Key:          "mq.dispatcher.mergeCheckInterval",
		Version:      "2.4.4",
		DefaultValue: "0.1",
		Doc:          `the interval time(in seconds) for dispatcher to check whether to merge`,
		Export:       true,
	}
	p.CheckInterval.Init(base.mgr)

	p.MaxPositionTsGap = ParamItem{
		Key:          "mq.dispatcher.maxPositionGapInMinutes",
		Version:      "2.5",
		DefaultValue: "60",
		Doc:          `The max position timestamp gap in minutes.`,
	}
	p.MaxPositionTsGap.Init(base.mgr)

	p.EnablePursuitMode = ParamItem{
		Key:          "mq.enablePursuitMode",
		Version:      "2.3.0",
		DefaultValue: "true",
		Doc:          `Default value: "true"`,
		Export:       true,
	}
	p.EnablePursuitMode.Init(base.mgr)

	p.PursuitLag = ParamItem{
		Key:          "mq.pursuitLag",
		Version:      "2.3.0",
		DefaultValue: "10",
		Doc:          `time tick lag threshold to enter pursuit mode, in seconds`,
		Export:       true,
	}
	p.PursuitLag.Init(base.mgr)

	p.PursuitBufferSize = ParamItem{
		Key:          "mq.pursuitBufferSize",
		Version:      "2.3.0",
		DefaultValue: "8388608", // 8 MB
		Doc:          `pursuit mode buffer size in bytes`,
		Export:       true,
	}
	p.PursuitBufferSize.Init(base.mgr)

	p.PursuitBufferTime = ParamItem{
		Key:          "mq.pursuitBufferTime",
		Version:      "2.4.12",
		DefaultValue: "60", // 60 s
		Doc:          `pursuit mode buffer time in seconds`,
		Export:       true,
	}
	p.PursuitBufferTime.Init(base.mgr)

	p.MQBufSize = ParamItem{
		Key:          "mq.mqBufSize",
		Version:      "2.3.0",
		DefaultValue: "16",
		Doc:          `MQ client consumer buffer length`,
		Export:       true,
	}
	p.MQBufSize.Init(base.mgr)

	p.ReceiveBufSize = ParamItem{
		Key:          "mq.receiveBufSize",
		Version:      "2.3.0",
		DefaultValue: "16",
		Doc:          "MQ consumer chan buffer length",
	}
	p.ReceiveBufSize.Init(base.mgr)

	p.IgnoreBadPosition = ParamItem{
		Key:          "mq.ignoreBadPosition",
		Version:      "2.3.16",
		DefaultValue: "false",
		Doc:          "A switch for ignoring message queue failing to parse message ID from checkpoint position. Usually caused by switching among different mq implementations. May caused data loss when used by mistake",
	}
	p.IgnoreBadPosition.Init(base.mgr)
}

// /////////////////////////////////////////////////////////////////////////////
// --- woodpecker ---
type WoodpeckerConfig struct {
	// meta
	MetaType   ParamItem `refreshable:"false"`
	MetaPrefix ParamItem `refreshable:"false"`

	// MaxMessageSize is Milvus' target upper bound for one Woodpecker WAL
	// record. Woodpecker does not enforce a corresponding single-entry hard
	// limit; the WAL layer uses this value as its chunk threshold (#52474).
	MaxMessageSize ParamItem `refreshable:"true"`

	// client
	AppendQueueSize                 ParamItem `refreshable:"true"`
	AppendMaxRetries                ParamItem `refreshable:"true"`
	AppendMaxBatchEntries           ParamItem `refreshable:"false"`
	AppendMaxBatchBytes             ParamItem `refreshable:"false"`
	SegmentRollingMaxSize           ParamItem `refreshable:"true"`
	SegmentRollingMaxTime           ParamItem `refreshable:"true"`
	SegmentRollingMaxBlocks         ParamItem `refreshable:"true"`
	AuditorMaxInterval              ParamItem `refreshable:"true"`
	AuditorCompactionAttemptTimeout ParamItem `refreshable:"false"`
	AuditorCompactionPassBudget     ParamItem `refreshable:"false"`
	DirectReadEnabled               ParamItem `refreshable:"false"`
	DirectReadMaxBatchSize          ParamItem `refreshable:"false"`
	DirectReadMaxFetchThreads       ParamItem `refreshable:"false"`

	// Client operational bounds, captured when the Woodpecker client is built.
	AppendSendTimeout           ParamItem `refreshable:"false"`
	QuorumSelectNodesTimeout    ParamItem `refreshable:"false"`
	ClientGRPCDialTimeout       ParamItem `refreshable:"false"`
	ClientGRPCBackoffBaseDelay  ParamItem `refreshable:"false"`
	ClientGRPCBackoffMultiplier ParamItem `refreshable:"false"`
	ClientGRPCBackoffJitter     ParamItem `refreshable:"false"`
	ClientGRPCBackoffMaxDelay   ParamItem `refreshable:"false"`
	ClientReadActiveTimeout     ParamItem `refreshable:"false"`
	ClientReadSettledTimeout    ParamItem `refreshable:"false"`
	SkipRangeRefreshInterval    ParamItem `refreshable:"false"`

	// quorum configuration
	// Buffer pools for different regions
	QuorumBufferPools ParamItem `refreshable:"true"`

	// Quorum selection strategy
	QuorumAffinityMode ParamItem `refreshable:"true"`
	QuorumReplicas     ParamItem `refreshable:"true"`
	QuorumStrategy     ParamItem `refreshable:"true"`

	// Custom placement for replicas
	QuorumCustomPlacement ParamItem `refreshable:"true"`

	// logstore
	SyncMaxInterval                ParamItem `refreshable:"true"`
	SyncMaxIntervalForLocalStorage ParamItem `refreshable:"true"`
	SyncMaxIntervalForService      ParamItem `refreshable:"true"`
	SyncMaxBytes                   ParamItem `refreshable:"true"`
	SyncMaxEntries                 ParamItem `refreshable:"true"`
	FlushMaxRetries                ParamItem `refreshable:"true"`
	RetryInterval                  ParamItem `refreshable:"true"`
	FlushMaxSize                   ParamItem `refreshable:"true"`
	FlushMaxThreads                ParamItem `refreshable:"true"`
	CompactionSize                 ParamItem `refreshable:"true"`
	CompactionMaxParallelUploads   ParamItem `refreshable:"true"`
	CompactionMaxParallelReads     ParamItem `refreshable:"true"`
	CompactionTimeout              ParamItem `refreshable:"false"`
	CompactionMaxInflightMemory    ParamItem `refreshable:"false"`
	CompactionMemoryHighWatermark  ParamItem `refreshable:"false"`
	SyncSchedulerMaxWorkers        ParamItem `refreshable:"false"`
	ReaderMaxBatchSize             ParamItem `refreshable:"true"`
	ReaderMaxFetchThreads          ParamItem `refreshable:"true"`
	RetentionTTL                   ParamItem `refreshable:"true"`
	FencePolicyConditionWrite      ParamItem `refreshable:"true"`

	// storage
	StorageType       ParamItem `refreshable:"false"`
	ForceLocalStorage ParamItem `refreshable:"false"`
	RootPath          ParamItem `refreshable:"false"`
}

func (p *WoodpeckerConfig) Init(base *BaseTable) {
	p.MetaType = ParamItem{
		Key:          "woodpecker.meta.type",
		Version:      "2.6.0",
		DefaultValue: "etcd",
		Doc:          "The Type of the metadata provider. currently only support etcd.",
		Export:       true,
	}
	p.MetaType.Init(base.mgr)

	p.MetaPrefix = ParamItem{
		Key:          "woodpecker.meta.prefix",
		Version:      "2.6.0",
		DefaultValue: "woodpecker",
		Doc:          "The Prefix of the metadata provider, prepended with etcd.rootPath. default is woodpecker. Only takes effect on an etcd with no pre-existing woodpecker metadata under the legacy root 'woodpecker/' prefix; if legacy metadata is detected, the legacy prefix is reused for backward compatibility.",
		Export:       true,
	}
	p.MetaPrefix.Init(base.mgr)

	p.MaxMessageSize = ParamItem{
		Key:          "woodpecker.maxMessageSize",
		Version:      "3.0.2",
		DefaultValue: strconv.Itoa(10 * 1024 * 1024),
		Doc: `The target maximum size of each Woodpecker WAL record produced by Milvus. Unit: Byte.
Woodpecker does not enforce a corresponding single-entry hard limit. Milvus uses this value as the WAL-layer chunk threshold and splits larger payloads into multiple records.
Values below 256 KiB are clamped to 256 KiB. Invalid or out-of-range values fall back to the default 10 MiB limit.`,
		Export:    true,
		Formatter: walMessageSizeFormatter("woodpecker.maxMessageSize", 10*1024*1024),
	}
	p.MaxMessageSize.Init(base.mgr)

	p.AppendQueueSize = ParamItem{
		Key:          "woodpecker.client.segmentAppend.queueSize",
		Version:      "2.6.0",
		DefaultValue: "10000",
		Doc:          "The size of the queue for pending messages to be sent of each log.",
		Export:       true,
	}
	p.AppendQueueSize.Init(base.mgr)

	p.AppendMaxRetries = ParamItem{
		Key:          "woodpecker.client.segmentAppend.maxRetries",
		Version:      "2.6.0",
		DefaultValue: "3",
		Doc:          "Maximum number of retries for segment append operations.",
		Export:       true,
	}
	p.AppendMaxRetries.Init(base.mgr)

	p.AppendMaxBatchEntries = ParamItem{
		Key:          "woodpecker.client.segmentAppend.maxBatchEntries",
		Version:      "2.6.0",
		DefaultValue: "1000",
		Doc:          "Client-side group commit: max consecutive appends coalesced into one AddEntries request. Opportunistic (only batches already-queued ops, adds no latency at low load). Set to 1 to disable batching.",
		Export:       true,
	}
	p.AppendMaxBatchEntries.Init(base.mgr)

	p.AppendMaxBatchBytes = ParamItem{
		Key:          "woodpecker.client.segmentAppend.maxBatchBytes",
		Version:      "2.6.0",
		DefaultValue: "2000000",
		Doc:          "Max total payload (bytes) of a coalesced batch, default 2MB. A batch closes once it reaches maxBatchEntries or its payload reaches maxBatchBytes; the first entry is always taken, so a batch may exceed the byte cap by one entry. Set to 0 to remove the byte limit (bounded by maxBatchEntries only). Ignored when maxBatchEntries <= 1.",
		Export:       true,
	}
	p.AppendMaxBatchBytes.Init(base.mgr)

	p.SegmentRollingMaxSize = ParamItem{
		Key:          "woodpecker.client.segmentRollingPolicy.maxSize",
		Version:      "2.6.0",
		DefaultValue: "256M",
		Doc:          "Maximum size of a segment.",
		Export:       true,
	}
	p.SegmentRollingMaxSize.Init(base.mgr)

	p.SegmentRollingMaxTime = ParamItem{
		Key:          "woodpecker.client.segmentRollingPolicy.maxInterval",
		Version:      "2.6.0",
		DefaultValue: "10m",
		Doc:          "Maximum interval between two segments, default is 10 minutes.",
		Export:       true,
	}
	p.SegmentRollingMaxTime.Init(base.mgr)

	p.SegmentRollingMaxBlocks = ParamItem{
		Key:          "woodpecker.client.segmentRollingPolicy.maxBlocks",
		Version:      "2.6.0",
		DefaultValue: "1000",
		Doc:          "Maximum number of blocks in a segment",
		Export:       true,
	}
	p.SegmentRollingMaxBlocks.Init(base.mgr)

	p.AuditorMaxInterval = ParamItem{
		Key:          "woodpecker.client.auditor.maxInterval",
		Version:      "2.6.0",
		DefaultValue: "10s",
		Doc:          "Maximum interval between two auditing operations, default is 10 seconds.",
		Export:       true,
	}
	p.AuditorMaxInterval.Init(base.mgr)

	p.AuditorCompactionAttemptTimeout = ParamItem{
		Key:          "woodpecker.client.auditor.compactionAttemptTimeout",
		Version:      "3.0.2",
		DefaultValue: "330s",
		Doc: `How long this client waits for one logstore node to answer one compaction request.
It travels to the node as the gRPC deadline; the node applies its own ceiling
(woodpecker.logstore.segmentCompactionPolicy.timeout) on top and the shorter of the two applies.
Raise it together with that ceiling: on its own it has no effect while it stays above the node's.`,
		Export: true,
	}
	p.AuditorCompactionAttemptTimeout.Init(base.mgr)

	p.AuditorCompactionPassBudget = ParamItem{
		Key:          "woodpecker.client.auditor.compactionPassBudget",
		Version:      "3.0.2",
		DefaultValue: "60s",
		Doc: `How long one auditor cycle keeps starting compactions. It is a start deadline, not a cap on the
cycle: once spent no further segment is begun, but one already running finishes, so a cycle can
overrun this by one segment. Raise it to trade the timeliness of the auditor's other passes
(truncate state, snapshot publication, orphan sweep) for compaction throughput.`,
		Export: true,
	}
	p.AuditorCompactionPassBudget.Init(base.mgr)

	p.DirectReadEnabled = ParamItem{
		Key:          "woodpecker.client.directRead.enabled",
		Version:      "2.6.0",
		DefaultValue: "true",
		Doc:          "Whether the Woodpecker client reads sealed segments directly from object storage in service storage mode.",
		Export:       true,
	}
	p.DirectReadEnabled.Init(base.mgr)

	p.DirectReadMaxBatchSize = ParamItem{
		Key:          "woodpecker.client.directRead.maxBatchSize",
		Version:      "2.6.0",
		DefaultValue: "16M",
		Doc:          "Maximum batch size for direct reads from object storage in service storage mode.",
		Export:       true,
	}
	p.DirectReadMaxBatchSize.Init(base.mgr)

	p.DirectReadMaxFetchThreads = ParamItem{
		Key:          "woodpecker.client.directRead.maxFetchThreads",
		Version:      "2.6.0",
		DefaultValue: "4",
		Doc:          "Maximum number of concurrent fetch threads used by Woodpecker direct reads from object storage.",
		Export:       true,
	}
	p.DirectReadMaxFetchThreads.Init(base.mgr)

	p.AppendSendTimeout = ParamItem{
		Key:          "woodpecker.client.segmentAppend.sendTimeout",
		Version:      "3.0.2",
		DefaultValue: "2s",
		Doc:          "Timeout for opening an append stream and receiving buffered responses from one replica in service mode; excludes durability acknowledgement and total append latency. Requires restart. Non-positive duration values retain Woodpecker defaults.",
		Export:       true,
	}
	p.AppendSendTimeout.Init(base.mgr)

	p.QuorumSelectNodesTimeout = ParamItem{
		Key:          "woodpecker.client.quorum.selectNodesTimeout",
		Version:      "3.0.2",
		DefaultValue: "2s",
		Doc:          "Timeout for one SelectNodes call to one seed in service mode; expiry allows trying the next seed. Requires restart. Non-positive duration values retain Woodpecker defaults.",
		Export:       true,
	}
	p.QuorumSelectNodesTimeout.Init(base.mgr)

	p.ClientGRPCDialTimeout = ParamItem{
		Key:          "woodpecker.client.grpc.dialTimeout",
		Version:      "3.0.2",
		DefaultValue: "1s",
		Doc:          "Minimum connection attempt timeout for the Woodpecker client dialing logstores. Independent of Milvus internal gRPC clients. Requires restart. Non-positive duration values retain Woodpecker defaults.",
		Export:       true,
	}
	p.ClientGRPCDialTimeout.Init(base.mgr)

	p.ClientGRPCBackoffBaseDelay = ParamItem{
		Key:          "woodpecker.client.grpc.connectBackoff.baseDelay",
		Version:      "3.0.2",
		DefaultValue: "100ms",
		Doc:          "Initial delay between failed connection attempts to a Woodpecker logstore; not an RPC retry delay. Requires restart. Non-positive duration values retain Woodpecker defaults.",
		Export:       true,
	}
	p.ClientGRPCBackoffBaseDelay.Init(base.mgr)

	p.ClientGRPCBackoffMultiplier = ParamItem{
		Key:          "woodpecker.client.grpc.connectBackoff.multiplier",
		Version:      "3.0.2",
		DefaultValue: "1.6",
		Doc:          "Growth multiplier for connection backoff; must be finite and at least 1. Requires restart.",
		Export:       true,
	}
	p.ClientGRPCBackoffMultiplier.Init(base.mgr)

	p.ClientGRPCBackoffJitter = ParamItem{
		Key:          "woodpecker.client.grpc.connectBackoff.jitter",
		Version:      "3.0.2",
		DefaultValue: "0.2",
		Doc:          "Connection backoff jitter fraction, between 0 and 1. Requires restart.",
		Export:       true,
	}
	p.ClientGRPCBackoffJitter.Init(base.mgr)

	p.ClientGRPCBackoffMaxDelay = ParamItem{
		Key:          "woodpecker.client.grpc.connectBackoff.maxDelay",
		Version:      "3.0.2",
		DefaultValue: "3s",
		Doc:          "Maximum connection backoff delay; must be at least baseDelay. Invalid backoff settings retain Woodpecker defaults as a group. Requires restart. Non-positive duration values retain Woodpecker defaults.",
		Export:       true,
	}
	p.ClientGRPCBackoffMaxDelay.Init(base.mgr)

	p.ClientReadActiveTimeout = ParamItem{
		Key:          "woodpecker.client.segmentRead.activeTimeout",
		Version:      "3.0.2",
		DefaultValue: "3s",
		Doc:          "Timeout per replica read of an Active segment in service mode. A timed-out pass may retry with settledTimeout. Must not exceed settledTimeout; invalid pairs retain Woodpecker defaults. Requires restart. Non-positive duration values retain Woodpecker defaults.",
		Export:       true,
	}
	p.ClientReadActiveTimeout.Init(base.mgr)

	p.ClientReadSettledTimeout = ParamItem{
		Key:          "woodpecker.client.segmentRead.settledTimeout",
		Version:      "3.0.2",
		DefaultValue: "20s",
		Doc:          "Timeout per replica read for other segments and embedded storage, and the longer retry pass for Active segments. Does not bound direct object-storage reads. Requires restart. Non-positive duration values retain Woodpecker defaults.",
		Export:       true,
	}
	p.ClientReadSettledTimeout.Init(base.mgr)

	p.SkipRangeRefreshInterval = ParamItem{
		Key:          "woodpecker.client.skipRangeRefreshInterval",
		Version:      "3.0.2",
		DefaultValue: "10s",
		Doc:          "Minimum interval between background refreshes of operator-declared skip ranges when stalled readers ask. Reads use the cached copy; reader report ticks also affect propagation. Not a maximum cache age. Requires restart. Values below 1s retain Woodpecker defaults; whole seconds are used.",
		Export:       true,
	}
	p.SkipRangeRefreshInterval.Init(base.mgr)

	// Buffer pools for different regions
	p.QuorumBufferPools = ParamItem{
		Key:          "woodpecker.client.quorum.quorumBufferPools",
		Version:      "2.6.0",
		DefaultValue: "",
		Doc: `Quorum Buffer Pools: Define groups of nodes for different purposes
Example configuration below:
  - name: region1 # Name of the region pool
    seeds: [n1,n2,n3] # List of seed node addresses for this pool
  - name: region2 # Name of the region pool
    seeds: [n4,n5,n6] # List of seed node addresses for this pool`,
		Export:      true,
		Sensitivity: Sensitive,
	}
	p.QuorumBufferPools.Init(base.mgr)

	// Quorum selection strategy
	p.QuorumAffinityMode = ParamItem{
		Key:          "woodpecker.client.quorum.quorumSelectStrategy.affinityMode",
		Version:      "2.6.0",
		DefaultValue: "soft",
		Doc:          "Affinity mode for node selection rules. Valid values: [soft, hard]",
		Export:       true,
	}
	p.QuorumAffinityMode.Init(base.mgr)

	p.QuorumReplicas = ParamItem{
		Key:          "woodpecker.client.quorum.quorumSelectStrategy.replicas",
		Version:      "2.6.0",
		DefaultValue: "3",
		Doc:          "Number of replicas in the quorum ensemble. Valid values: [3, 5]",
		Export:       true,
	}
	p.QuorumReplicas.Init(base.mgr)

	p.QuorumStrategy = ParamItem{
		Key:          "woodpecker.client.quorum.quorumSelectStrategy.strategy",
		Version:      "2.6.0",
		DefaultValue: "random",
		Doc: `Node selection strategy
Valid values: [random, single-az-single-rg, single-az-multi-rg, multi-az-single-rg, multi-az-multi-rg, cross-region, custom]
random: nodes are selected randomly
single-az-single-rg: All nodes in same availability zone and resource group
single-az-multi-rg: Same availability zone, multiple resource groups
multi-az-single-rg: Multiple availability zones, single resource group
multi-az-multi-rg: Multiple availability zones and resource groups
cross-region: Nodes across different regions for maximum durability
custom: Use custom expressions defined below`,
		Export: true,
	}
	p.QuorumStrategy.Init(base.mgr)

	// Custom placement for replica 1
	p.QuorumCustomPlacement = ParamItem{
		Key:          "woodpecker.client.quorum.quorumSelectStrategy.customPlacement",
		Version:      "2.6.0",
		DefaultValue: "",
		Doc: `Custom expressions for node selection (only used when strategy is 'custom')
Example configuration below:
  - name: replica-1
    region: "default-region-pool"
    az: "az-1"
    resourceGroup: "rg.*"
  - name: replica-2
    region: "default-region-pool"
    az: "az-2"
    resourceGroup: "rg.*"
  - name: replica-3
    region: "default-region-pool"
    az: "az.*"
    resourceGroup: "rg.*"`,
		Export: true,
	}
	p.QuorumCustomPlacement.Init(base.mgr)

	p.SyncMaxInterval = ParamItem{
		Key:          "woodpecker.logstore.segmentSyncPolicy.maxInterval",
		Version:      "2.6.0",
		DefaultValue: "200ms",
		Doc:          "Maximum interval between two sync operations, default is 200 milliseconds.",
		Export:       true,
	}
	p.SyncMaxInterval.Init(base.mgr)

	p.SyncMaxIntervalForLocalStorage = ParamItem{
		Key:          "woodpecker.logstore.segmentSyncPolicy.maxIntervalForLocalStorage",
		Version:      "2.6.0",
		DefaultValue: "10ms",
		Doc:          "Maximum interval between two sync operations local storage backend, default is 10 milliseconds.",
		Export:       true,
	}
	p.SyncMaxIntervalForLocalStorage.Init(base.mgr)

	p.SyncMaxIntervalForService = ParamItem{
		Key:          "woodpecker.logstore.segmentSyncPolicy.maxIntervalForService",
		Version:      "2.6.0",
		DefaultValue: "10ms",
		Doc:          "Maximum interval between two sync operations for woodpecker service-storage mode (woodpecker.storage.type=service), default is 10 milliseconds. Only takes effect on standalone woodpecker log-store servers (staged-storage writer); it is not consumed by milvus embedded mode. A larger interval coalesces more entries per flush to raise QPS under small-batch high-concurrency writes, at the cost of up to that much extra durability latency. Note this raises the interval from woodpecker's built-in 1ms default, changing the sync cadence for existing service-mode deployments.",
		Export:       true,
	}
	p.SyncMaxIntervalForService.Init(base.mgr)

	p.SyncMaxEntries = ParamItem{
		Key:          "woodpecker.logstore.segmentSyncPolicy.maxEntries",
		Version:      "2.6.0",
		DefaultValue: "10000",
		Doc:          "Maximum entries number of write buffer.",
		Export:       true,
	}
	p.SyncMaxEntries.Init(base.mgr)

	p.SyncMaxBytes = ParamItem{
		Key:          "woodpecker.logstore.segmentSyncPolicy.maxBytes",
		Version:      "2.6.0",
		DefaultValue: "256M",
		Doc:          "Maximum size of write buffer in bytes.",
		Export:       true,
	}
	p.SyncMaxBytes.Init(base.mgr)

	p.FlushMaxRetries = ParamItem{
		Key:          "woodpecker.logstore.segmentSyncPolicy.maxFlushRetries",
		Version:      "2.6.0",
		DefaultValue: "5",
		Doc:          "Maximum size of write buffer in bytes.",
		Export:       true,
	}
	p.FlushMaxRetries.Init(base.mgr)

	p.FlushMaxSize = ParamItem{
		Key:          "woodpecker.logstore.segmentSyncPolicy.maxFlushSize",
		Version:      "2.6.0",
		DefaultValue: "2M",
		Doc:          "Maximum size of a fragment in bytes to flush.",
		Export:       true,
	}
	p.FlushMaxSize.Init(base.mgr)

	p.RetryInterval = ParamItem{
		Key:          "woodpecker.logstore.segmentSyncPolicy.retryInterval",
		Version:      "2.6.0",
		DefaultValue: "1000ms",
		Doc:          "Maximum interval between two retries. default is 1000 milliseconds.",
		Export:       true,
	}
	p.RetryInterval.Init(base.mgr)

	p.FlushMaxThreads = ParamItem{
		Key:          "woodpecker.logstore.segmentSyncPolicy.maxFlushThreads",
		Version:      "2.6.0",
		DefaultValue: "32",
		Doc:          "Maximum number of threads to flush data",
		Export:       true,
	}
	p.FlushMaxThreads.Init(base.mgr)

	p.CompactionSize = ParamItem{
		Key:          "woodpecker.logstore.segmentCompactionPolicy.maxSize",
		Version:      "2.6.0",
		DefaultValue: "2M",
		Doc:          "The maximum size of the merged files.",
		Export:       true,
	}
	p.CompactionSize.Init(base.mgr)

	p.CompactionMaxParallelUploads = ParamItem{
		Key:          "woodpecker.logstore.segmentCompactionPolicy.maxParallelUploads",
		Version:      "2.6.0",
		DefaultValue: "4",
		Doc:          "The maximum number of parallel upload threads for compaction.",
		Export:       true,
	}
	p.CompactionMaxParallelUploads.Init(base.mgr)

	p.CompactionMaxParallelReads = ParamItem{
		Key:          "woodpecker.logstore.segmentCompactionPolicy.maxParallelReads",
		Version:      "2.6.0",
		DefaultValue: "8",
		Doc:          "The maximum number of parallel read threads for compaction.",
		Export:       true,
	}
	p.CompactionMaxParallelReads.Init(base.mgr)

	p.CompactionTimeout = ParamItem{
		Key:          "woodpecker.logstore.segmentCompactionPolicy.timeout",
		Version:      "3.0.2",
		DefaultValue: "300s",
		Doc: `Ceiling on how long one compaction may run on a logstore node. This is the node's guardrail, not a
per-tenant policy: one node serves many logs from this single value, and it exists so no one
request can hold a node's compaction resources indefinitely.`,
		Export: true,
	}
	p.CompactionTimeout.Init(base.mgr)

	p.CompactionMaxInflightMemory = ParamItem{
		Key:     "woodpecker.logstore.segmentCompactionPolicy.maxInflightMemory",
		Version: "3.0.2",
		// Decimal, matching woodpecker's own default exactly: "1G" would parse as 2^30 here and
		// quietly raise the ceiling by 7% relative to what the library ships with.
		DefaultValue: "1000000000",
		Doc: `Memory a logstore node will reserve for the compactions it runs at once, across every log it
serves. Absolute rather than a share of the pod: useful compaction concurrency saturates on
object-storage bandwidth long before memory, so a larger node does not need a larger allowance.
Raise it alongside maxSize or maxParallelUploads, which raise what one compaction costs.
Compactions beyond it are refused, not queued, and retried on a later auditor cycle.`,
		Export: true,
	}
	p.CompactionMaxInflightMemory.Init(base.mgr)

	p.CompactionMemoryHighWatermark = ParamItem{
		Key:          "woodpecker.logstore.segmentCompactionPolicy.memoryHighWatermark",
		Version:      "3.0.2",
		DefaultValue: "0.7",
		Doc: `Stop taking on new compactions once a logstore node's memory usage passes this fraction of its
limit, whatever is using it -- maxInflightMemory above only accounts for compaction. Applies only
where a container memory limit can be read; on bare metal, with no limit set, or if detection
fails, it is skipped rather than measured against host memory.`,
		Export: true,
	}
	p.CompactionMemoryHighWatermark.Init(base.mgr)

	p.SyncSchedulerMaxWorkers = ParamItem{
		Key:          "woodpecker.logstore.syncScheduler.maxWorkers",
		Version:      "3.0.2",
		DefaultValue: "32",
		Doc: `Workers in a logstore node's shared flush pool, as a plain count. Each one blocks in fdatasync
while a flush is in flight, so this bounds concurrent syncs, not CPU usage. Tune it from the
volume's IOPS budget: workers ~= target IOPS x fsync latency. Past the point where the device
saturates, more workers buy queueing rather than throughput.`,
		Export: true,
	}
	p.SyncSchedulerMaxWorkers.Init(base.mgr)

	p.ReaderMaxBatchSize = ParamItem{
		Key:          "woodpecker.logstore.segmentReadPolicy.maxBatchSize",
		Version:      "2.6.0",
		DefaultValue: "16M",
		Doc:          "Maximum size of a batch in bytes.",
		Export:       true,
	}
	p.ReaderMaxBatchSize.Init(base.mgr)

	p.ReaderMaxFetchThreads = ParamItem{
		Key:          "woodpecker.logstore.segmentReadPolicy.maxFetchThreads",
		Version:      "2.6.0",
		DefaultValue: "32",
		Doc:          "Maximum number of threads to fetch data.",
		Export:       true,
	}
	p.ReaderMaxFetchThreads.Init(base.mgr)

	p.RetentionTTL = ParamItem{
		Key:          "woodpecker.logstore.retentionPolicy.ttl",
		Version:      "2.6.0",
		DefaultValue: "72h",
		FallbackKeys: []string{"streaming.walTruncate.retentionInterval"},
		Doc:          "Time to live for truncated segments in seconds, default is 72h",
		Export:       true,
	}
	p.RetentionTTL.Init(base.mgr)

	p.FencePolicyConditionWrite = ParamItem{
		Key:          "woodpecker.logstore.fencePolicy.conditionWrite",
		Version:      "2.6.0",
		DefaultValue: "auto",
		Doc: `Enable conditional write for embedded mode, default is auto, which will automatically detect whether the storage supports conditional write.
Valid values: [auto, enable, disable]`,
		Export: true,
	}
	p.FencePolicyConditionWrite.Init(base.mgr)

	p.StorageType = ParamItem{
		Key:          "woodpecker.storage.type",
		Version:      "2.6.0",
		DefaultValue: "minio",
		Doc:          "The Type of the storage provider. Valid values: [minio, local, service]",
		Export:       true,
	}
	p.StorageType.Init(base.mgr)

	p.ForceLocalStorage = ParamItem{
		Key:          "woodpecker.storage.forceLocalStorage",
		Version:      "2.6.14",
		DefaultValue: "false",
		Doc:          "Force using local storage in cluster mode. Not recommended unless you know what you are doing.",
		Export:       false,
	}
	p.ForceLocalStorage.Init(base.mgr)

	p.RootPath = ParamItem{
		Key:          "woodpecker.storage.rootPath",
		Version:      "2.6.0",
		DefaultValue: "default",
		Doc:          "With 'default', the root is localStorage.path/wp. For embedded local storage, provision localStorage.path and Milvus creates its wp subdirectory. Provision an explicitly configured local root before startup.",
		Export:       true,
		Sensitivity:  Sensitive,
	}
	p.RootPath.Init(base.mgr)
}

// /////////////////////////////////////////////////////////////////////////////
// PulsarProducerAccessModeExclusive is the default producer access mode for Pulsar WALs.
const PulsarProducerAccessModeExclusive = "exclusive"

// PulsarProducerAccessModeExclusiveWithFencing opts in to fencing on supported direct brokers.
const PulsarProducerAccessModeExclusiveWithFencing = "exclusiveWithFencing"

// --- pulsar ---
type PulsarConfig struct {
	Address            ParamItem `refreshable:"false"`
	Port               ParamItem `refreshable:"false"`
	WebAddress         ParamItem `refreshable:"false"`
	WebPort            ParamItem `refreshable:"false"`
	MaxMessageSize     ParamItem `refreshable:"true"`
	MessageReserveSize ParamItem `refreshable:"true"`

	// support auth
	AuthPlugin ParamItem `refreshable:"false"`
	AuthParams ParamItem `refreshable:"false"`

	// support tenant
	Tenant    ParamItem `refreshable:"false"`
	Namespace ParamItem `refreshable:"false"`

	// Global request timeout
	RequestTimeout ParamItem `refreshable:"false"`

	// Enable Client side metrics
	EnableClientMetrics ParamItem `refreshable:"false"`

	BacklogAutoClearBytes ParamItem `refreshable:"false"`

	ProducerAccessMode       ParamItem `refreshable:"false"`
	ProducerCompressionType  ParamItem `refreshable:"false"`
	ProducerCompressionLevel ParamItem `refreshable:"false"`

	ProducerCreateTimeout ParamItem `refreshable:"true"`
}

// GetMessageSizeLimitsFor reserves space for record properties and broker metadata
// under the active backend limit. The remainder holds one framed payload chunk.
func (p *PulsarConfig) GetMessageSizeLimitsFor(maxMessageSize int) (int, int) {
	return maxMessageSize, normalizePulsarMessageReserve(maxMessageSize, p.MessageReserveSize.GetAsInt())
}

func normalizePulsarMessageReserve(maxMessageSize, messageReserveSize int) int {
	if maxMessageSize <= 0 {
		return 0
	}
	if messageReserveSize >= minPulsarMessageReserveSize && messageReserveSize <= maxMessageSize-MinWALRecordBudget {
		return messageReserveSize
	}
	// Bounded WAL configuration is normalized to at least 256 KiB before it
	// reaches this helper, so the default reserve always leaves the minimum
	// record budget in production.
	// Keep the smaller-limit branches defensive for direct callers and
	// rate-limit the persistent misconfiguration warning globally by call site.
	//
	// Prefer the generous default; fall back to the minimum envelope headroom
	// when a direct caller supplies a smaller limit. Zero is used only when that
	// limit is too small to reserve anything at all, which disables chunking
	// rather than emitting records that are guaranteed to be rejected.
	fallback := 0
	switch {
	case defaultPulsarMessageReserveSize <= maxMessageSize-MinWALRecordBudget:
		fallback = defaultPulsarMessageReserveSize
	case minPulsarMessageReserveSize <= maxMessageSize-MinWALRecordBudget:
		fallback = minPulsarMessageReserveSize
	}
	mlog.RatedWarn(context.TODO(), rate.Limit(1.0/60.0),
		"pulsar.messageReserveSize does not fit under the active WAL message size limit, falling back",
		mlog.Int("configuredReserve", messageReserveSize),
		mlog.Int("maxMessageSize", maxMessageSize),
		mlog.Int("effectiveReserve", fallback))
	return fallback
}

func (p *PulsarConfig) Init(base *BaseTable) {
	p.Port = ParamItem{
		Key:          "pulsar.port",
		Version:      "2.0.0",
		DefaultValue: "6650",
		Doc:          "Port of Pulsar service.",
		Export:       true,
		Sensitivity:  Sensitive,
	}
	p.Port.Init(base.mgr)

	// due to implicit rule of MQ priority，the default address should be empty
	p.Address = ParamItem{
		Key:          "pulsar.address",
		Version:      "2.0.0",
		DefaultValue: "",
		Formatter: func(addr string) string {
			if addr == "" {
				return ""
			}
			if strings.Contains(addr, ":") {
				return addr
			}
			port, _ := p.Port.get()
			return "pulsar://" + addr + ":" + port
		},
		Doc: `IP address of Pulsar service.
Environment variable: PULSAR_ADDRESS
pulsar.address and pulsar.port together generate the valid access to Pulsar.
Pulsar preferentially acquires the valid IP address from the environment variable PULSAR_ADDRESS when Milvus is started.
Default value applies when Pulsar is running on the same network with Milvus.`,
		Export:      true,
		Sensitivity: Sensitive,
	}
	p.Address.Init(base.mgr)

	p.WebPort = ParamItem{
		Key:          "pulsar.webport",
		Version:      "2.0.0",
		DefaultValue: "80",
		Doc:          "Web port of of Pulsar service. If you connect direcly without proxy, should use 8080.",
		Export:       true,
		Sensitivity:  Sensitive,
	}
	p.WebPort.Init(base.mgr)

	p.WebAddress = ParamItem{
		Key:          "pulsar.webaddress",
		Version:      "2.0.0",
		DefaultValue: "",
		Sensitivity:  Sensitive,
		Doc: `Web address of the Pulsar admin REST API, used to clean up subscriptions. It must be a full url with scheme, e.g. http://pulsar-web:8080.
Empty by default, in which case http://<host of pulsar.address>:<pulsar.webport> is used. Set it only if the admin API is not reachable there, e.g. behind a proxy or over https.`,
		Export: true,
		Formatter: func(add string) string {
			add = strings.TrimSpace(add)
			if add != "" {
				// An explicit web address is used as is, but unlike pulsar.address it has to carry
				// its scheme: the admin API may be served over https, so it cannot be guessed here.
				u, err := url.Parse(add)
				if err == nil && u.Host != "" && (u.Scheme == "http" || u.Scheme == "https") {
					return add
				}
				// The configured URL may contain credentials or private topology.
				mlog.Warn(context.TODO(), "pulsar.webaddress is not an http(s) url, using the address derived from pulsar.address")
			}
			pulsarURL, err := url.ParseRequestURI(p.Address.GetValue())
			if err != nil {
				// URL parser errors include the input, which can carry credentials.
				mlog.Info(context.TODO(), "failed to parse pulsar config, assume pulsar not used")
				return ""
			}
			// pulsar.address may be a multi-host service url such as
			// pulsar://host1:6650,host2:6650, which url.Hostname() cannot handle.
			// Derive the web address from the first host.
			host := pulsarURL.Host
			if idx := strings.Index(host, ","); idx >= 0 {
				host = host[:idx]
			}
			if hostOnly, _, err := net.SplitHostPort(host); err == nil {
				host = hostOnly
			} else {
				// no port in the host; strip IPv6 brackets so that JoinHostPort adds them back
				host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
			}
			return "http://" + net.JoinHostPort(host, p.WebPort.GetValue())
		},
	}
	p.WebAddress.Init(base.mgr)

	p.MaxMessageSize = ParamItem{
		Key:          "pulsar.maxMessageSize",
		Version:      "2.0.0",
		DefaultValue: "2097152",
		Doc: `The maximum size of each message in Pulsar. Unit: Byte.
By default, Pulsar can transmit at most 2MB of data in a single message. The StreamingNode WAL layer splits larger payloads into multiple records that fit this limit.
Values below 256 KiB are clamped to 256 KiB. The Pulsar broker/proxy limit must be no smaller than this effective value; otherwise Pulsar can still reject records that Milvus considers valid. Invalid or out-of-range values fall back to the default 2 MiB limit.`,
		Export:    true,
		Formatter: walMessageSizeFormatter("pulsar.maxMessageSize", 2*1024*1024),
	}
	p.MaxMessageSize.Init(base.mgr)

	p.MessageReserveSize = ParamItem{
		Key:          "pulsar.messageReserveSize",
		Version:      "3.0.2",
		DefaultValue: strconv.Itoa(defaultPulsarMessageReserveSize),
		Doc: `Total headroom in bytes for WAL properties, chunk markers, broker metadata and compression under the active WAL limit.
Choose the total reserve manually. These examples include 8192 bytes for metadata plus worst-case Pulsar compression expansion.
ZSTD faster, default and better use the same reserve. All reserve values below are in bytes.
2 MiB limit  | LZ4 16432 | ZSTD 16384
5 MiB limit  | LZ4 28768 | ZSTD 28672
8 MiB limit  | LZ4 41104 | ZSTD 40960
20 MiB limit | LZ4 90449 | ZSTD 90112
The default 65536 covers the examples up to 8 MiB. Increase it for larger limits or more metadata.
The minimum reserve is 8192 bytes. At least 16384 bytes must remain for the chunk payload. Invalid values use the normalized fallback.`,
		Export: true,
		Formatter: func(value string) string {
			reserveSize, err := strconv.ParseInt(value, 10, 32)
			if err != nil || reserveSize < minPulsarMessageReserveSize {
				mlog.Warn(context.TODO(), "pulsar.messageReserveSize must be a 32-bit integer of at least the minimum envelope headroom, using default",
					mlog.String("configured", value),
					mlog.Int("minimum", minPulsarMessageReserveSize),
					mlog.Int("default", defaultPulsarMessageReserveSize))
				return strconv.Itoa(defaultPulsarMessageReserveSize)
			}
			return value
		},
	}
	p.MessageReserveSize.Init(base.mgr)

	p.Tenant = ParamItem{
		Key:          "pulsar.tenant",
		Sensitivity:  Sensitive,
		Version:      "2.2.0",
		DefaultValue: "public",
		Doc: `Pulsar can be provisioned for specific tenants with appropriate capacity allocated to the tenant.
To share a Pulsar instance among multiple Milvus instances, you can change this to an Pulsar tenant rather than the default one for each Milvus instance before you start them. However, if you do not want Pulsar multi-tenancy, you are advised to change msgChannel.chanNamePrefix.cluster to the different value.`,
		Export: true,
	}
	p.Tenant.Init(base.mgr)

	p.Namespace = ParamItem{
		Key:          "pulsar.namespace",
		Sensitivity:  Sensitive,
		Version:      "2.2.0",
		DefaultValue: "default",
		Doc:          "A Pulsar namespace is the administrative unit nomenclature within a tenant.",
		Export:       true,
	}
	p.Namespace.Init(base.mgr)

	p.AuthPlugin = ParamItem{
		Key:         "pulsar.authPlugin",
		Sensitivity: Sensitive,
		Version:     "2.2.0",
	}
	p.AuthPlugin.Init(base.mgr)

	p.AuthParams = ParamItem{
		Key:         "pulsar.authParams",
		Version:     "2.2.0",
		Sensitivity: Sensitive,
		Formatter: func(authParams string) string {
			jsonMap := make(map[string]string)
			params := strings.Split(authParams, ",")
			for _, param := range params {
				kv := strings.Split(param, ":")
				if len(kv) == 2 {
					jsonMap[kv[0]] = kv[1]
				}
			}

			jsonData, _ := json.Marshal(&jsonMap)
			return string(jsonData)
		},
	}
	p.AuthParams.Init(base.mgr)

	p.RequestTimeout = ParamItem{
		Key:          "pulsar.requestTimeout",
		Version:      "2.3.0",
		DefaultValue: "60",
		Doc:          "pulsar client global request timeout in seconds",
		Export:       true,
	}
	p.RequestTimeout.Init(base.mgr)

	p.EnableClientMetrics = ParamItem{
		Key:          "pulsar.enableClientMetrics",
		Version:      "2.3.0",
		DefaultValue: "true",
		Doc:          "Whether to register pulsar client metrics into milvus metrics path.",
		Export:       true,
	}
	p.EnableClientMetrics.Init(base.mgr)

	p.BacklogAutoClearBytes = ParamItem{
		Key:          "pulsar.backlogAutoClearBytes",
		Version:      "2.6.0",
		DefaultValue: "100m",
		Doc: `Perform a backlog cleanup every time the data of given bytes is written.
Because milvus use puslar reader to read the message, so if there's no pulsar subscriber when milvus running.
If the pulsar cluster open the backlog protection (backlogQuotaDefaultLimitBytes), the backlog exceed will reported to fail the write operation
set this option to non-zero will create a subscription seek to latest position to clear the pulsar backlog. 
If these options is non-zero, the wal data in pulsar is fully protected by retention policy, 
so admin of pulsar should give enough retention time to avoid the wal message lost.
If these options is zero, no subscription will be created, so pulsar cluster must close the backlog protection, otherwise the milvus can not recovered if backlog exceed.
If this option is zero or negative, it will be ignored and the default value (100m) will be used.`,
		Export: true,
	}
	p.BacklogAutoClearBytes.Init(base.mgr)

	p.ProducerAccessMode = ParamItem{
		Key:          "pulsar.producerAccessMode",
		Version:      "3.0.2",
		DefaultValue: PulsarProducerAccessModeExclusive,
		Doc: `The access mode of the pulsar producer that a streaming node creates for a wal topic, shared, exclusive or exclusiveWithFencing.
exclusive: the producer creation fails while another producer is connected to the topic, and the streaming coord retries the assignment.
exclusiveWithFencing: opt in to evicting the current producer. The SDK uses fencing only on a direct broker confirmed to run Pulsar 2.11.0 or later; older or unknown versions and proxy connections use exclusive.
An established fencing producer reconnects with exclusive access and its existing epoch so it cannot evict a newer owner.
shared: multiple producers can write to the topic at the same time.
exclusive access is enforced by pulsar broker 2.8.0 or later.
Use the same mode on streaming coord and streaming nodes. Requires restart.`,
		Export: true,
	}
	p.ProducerAccessMode.Init(base.mgr)

	p.ProducerCompressionType = ParamItem{
		Key:          "pulsar.producerCompressionType",
		Version:      "3.1.0",
		DefaultValue: "zstd",
		Doc: `Compression for new Pulsar WAL producers. Options are zstd, lz4 and none.
Omitted or invalid values use zstd, including on upgrade. Set none to keep writes uncompressed.
Restart streaming nodes after changing the compression type or level.`,
		Export: true,
	}
	p.ProducerCompressionType.Init(base.mgr)

	p.ProducerCompressionLevel = ParamItem{
		Key:          "pulsar.producerCompressionLevel",
		Version:      "3.1.0",
		DefaultValue: "faster",
		Doc: `ZSTD compression level. The Pulsar Go client maps faster, default and better to levels 1, 5 and 9 in CGO builds.
Omitted or invalid values use faster. Set default explicitly for level 5. Ignored for lz4 and none.`,
		Export: true,
	}
	p.ProducerCompressionLevel.Init(base.mgr)

	p.ProducerCreateTimeout = ParamItem{
		Key:          "pulsar.producerCreateTimeout",
		Version:      "3.0.2",
		DefaultValue: "1m",
		Doc: `The deadline for creating the pulsar producer when opening a wal, 1m by default.
It's ok to set it into duration string, such as 30s or 1m30s, see time.ParseDuration
Checked before and after a single creation attempt; the SDK call may return after this deadline.
A failed or expired open is retried by the streaming coord with a new assignment. 0 disables the deadline.`,
		Export: true,
	}
	p.ProducerCreateTimeout.Init(base.mgr)
}

// --- kafka ---
type KafkaConfig struct {
	Address                 ParamItem  `refreshable:"false"`
	SaslUsername            ParamItem  `refreshable:"false"`
	SaslPassword            ParamItem  `refreshable:"false"`
	SaslMechanisms          ParamItem  `refreshable:"false"`
	SecurityProtocol        ParamItem  `refreshable:"false"`
	KafkaUseSSL             ParamItem  `refreshable:"false"`
	KafkaTLSCert            ParamItem  `refreshable:"false"`
	KafkaTLSKey             ParamItem  `refreshable:"false"`
	KafkaTLSCACert          ParamItem  `refreshable:"false"`
	KafkaTLSKeyPassword     ParamItem  `refreshable:"false"`
	ProducerMessageMaxBytes ParamItem  `refreshable:"false"`
	ConsumerExtraConfig     ParamGroup `refreshable:"false"`
	ProducerExtraConfig     ParamGroup `refreshable:"false"`
	ReadTimeout             ParamItem  `refreshable:"true"`
	QueuedMessagesKbytes    ParamItem  `refreshable:"false"`
}

func (k *KafkaConfig) Init(base *BaseTable) {
	// due to implicit rule of MQ priority，the default address should be empty
	k.Address = ParamItem{
		Key:          "kafka.brokerList",
		DefaultValue: "localhost:9092",
		Version:      "2.1.0",
		Export:       true,
		Sensitivity:  Sensitive,
	}
	k.Address.Init(base.mgr)

	k.SaslUsername = ParamItem{
		Key:          "kafka.saslUsername",
		DefaultValue: "",
		Version:      "2.1.0",
		Export:       true,
		Sensitivity:  Sensitive,
	}
	k.SaslUsername.Init(base.mgr)

	k.SaslPassword = ParamItem{
		Key:          "kafka.saslPassword",
		DefaultValue: "",
		Version:      "2.1.0",
		Export:       true,
		Sensitivity:  Sensitive,
	}
	k.SaslPassword.Init(base.mgr)

	k.SaslMechanisms = ParamItem{
		Key:          "kafka.saslMechanisms",
		Sensitivity:  Sensitive,
		DefaultValue: "",
		Version:      "2.1.0",
		Export:       true,
	}
	k.SaslMechanisms.Init(base.mgr)

	k.SecurityProtocol = ParamItem{
		Key:          "kafka.securityProtocol",
		Sensitivity:  Sensitive,
		DefaultValue: "",
		Version:      "2.1.0",
		Export:       true,
	}
	k.SecurityProtocol.Init(base.mgr)

	k.KafkaUseSSL = ParamItem{
		Key:          "kafka.ssl.enabled",
		Sensitivity:  Sensitive,
		DefaultValue: "false",
		Version:      "2.3.11",
		Doc:          "whether to enable ssl mode",
		Export:       true,
	}
	k.KafkaUseSSL.Init(base.mgr)

	k.KafkaTLSCert = ParamItem{
		Key:         "kafka.ssl.tlsCert",
		Sensitivity: Sensitive,
		Version:     "2.3.11",
		Doc:         "path to client's public key (PEM) used for authentication",
		Export:      true,
	}
	k.KafkaTLSCert.Init(base.mgr)

	k.KafkaTLSKey = ParamItem{
		Key:         "kafka.ssl.tlsKey",
		Sensitivity: Sensitive,
		Version:     "2.3.11",
		Doc:         "path to client's private key (PEM) used for authentication",
		Export:      true,
	}
	k.KafkaTLSKey.Init(base.mgr)

	k.KafkaTLSCACert = ParamItem{
		Key:         "kafka.ssl.tlsCaCert",
		Sensitivity: Sensitive,
		Version:     "2.3.11",
		Doc:         "file or directory path to CA certificate(s) for verifying the broker's key",
		Export:      true,
	}
	k.KafkaTLSCACert.Init(base.mgr)

	k.KafkaTLSKeyPassword = ParamItem{
		Key:         "kafka.ssl.tlsKeyPassword",
		Version:     "2.3.11",
		Doc:         "private key passphrase for use with ssl.key.location and set_ssl_cert(), if any",
		Export:      true,
		Sensitivity: Sensitive,
	}
	k.KafkaTLSKeyPassword.Init(base.mgr)

	k.ProducerMessageMaxBytes = ParamItem{
		Key:          KafkaProducerConfigPrefix + "message.max.bytes",
		DefaultValue: strconv.Itoa(10 * 1024 * 1024),
		Version:      "3.0.0",
		Doc:          "Maximum size of a Kafka producer message in bytes. Values below 256 KiB are clamped to 256 KiB; invalid or out-of-range values fall back to the default 10 MiB. Kafka broker/topic limits must support the configured value. Requires a restart to take effect.",
		Export:       true,
		Immutable:    true,
		// A size bound that happens to live below the kafka.producer. prefix,
		// which is sensitive because librdkafka options are arbitrary. This one
		// is declared here, so it is not arbitrary.
		Sensitivity: NonSensitive,
		Formatter:   walMessageSizeFormatter(KafkaProducerConfigPrefix+"message.max.bytes", 10*1024*1024),
	}
	k.ProducerMessageMaxBytes.Init(base.mgr)

	// Sensitive as a group, with no NonSensitiveSuffixes, and both halves of
	// that are deliberate.
	//
	// Sensitive because the name-pattern fallback cannot classify librdkafka's
	// option names: "ssl.key.pem" carries an inline private key and matches no
	// pattern in the list, and neither do ssl.keystore.* or oauthbearer.*. The
	// cost is that ordinary tunables (compression.type, linger.ms) also read as
	// ***** through ShowConfigurations; that is diagnosability, and it is the
	// side to be wrong on when the alternative is publishing a private key.
	//
	// No suffix exemptions because NonSensitiveSuffixes matches a leaf name at
	// one level of nesting: exempting "compression.type" would register the leaf
	// "type" and let through anything under the prefix ending in it. Dotted
	// librdkafka names are not what that mechanism is shaped for.
	k.ConsumerExtraConfig = ParamGroup{
		KeyPrefix: "kafka.consumer.",
		Version:   "2.2.0",
		Sensitive: true,
	}
	k.ConsumerExtraConfig.Init(base.mgr)

	k.ProducerExtraConfig = ParamGroup{
		KeyPrefix: "kafka.producer.",
		Version:   "2.2.0",
		Sensitive: true,
	}
	k.ProducerExtraConfig.Init(base.mgr)

	k.ReadTimeout = ParamItem{
		Key:          "kafka.readTimeout",
		DefaultValue: "10",
		Version:      "2.3.1",
		Export:       true,
	}
	k.ReadTimeout.Init(base.mgr)

	k.QueuedMessagesKbytes = ParamItem{
		Key:          "kafka.queuedmaxkbytes",
		DefaultValue: "100000", // 100MB in kilo bytes
		Version:      "2.1.0",
		Export:       true,
	}
	k.QueuedMessagesKbytes.Init(base.mgr)
}

// /////////////////////////////////////////////////////////////////////////////
// --- rocksmq ---
type RocksmqConfig struct {
	Path          ParamItem `refreshable:"false"`
	LRUCacheRatio ParamItem `refreshable:"false"`
	PageSize      ParamItem `refreshable:"false"`
	// RetentionTimeInMinutes is the time of retention
	RetentionTimeInMinutes ParamItem `refreshable:"false"`
	// RetentionSizeInMB is the size of retention
	RetentionSizeInMB ParamItem `refreshable:"false"`
	// CompactionInterval is the Interval we trigger compaction,
	CompactionInterval ParamItem `refreshable:"false"`
	// TickerTimeInSeconds is the time of expired check, default 10 minutes
	TickerTimeInSeconds ParamItem `refreshable:"false"`
	// CompressionTypes is compression type of each level
	// len of CompressionTypes means num of rocksdb level.
	// only support {0,7}, 0 means no compress, 7 means zstd
	// default [0,7].
	CompressionTypes ParamItem `refreshable:"false"`
}

func (r *RocksmqConfig) Init(base *BaseTable) {
	r.Path = ParamItem{
		Key:     "rocksmq.path",
		Version: "2.0.0",
		Doc: `Prefix of the key to where Milvus stores data in RocksMQ.
Caution: Changing this parameter after using Milvus for a period of time will affect your access to old data.
It is recommended to change this parameter before starting Milvus for the first time.
Set an easy-to-identify root key prefix for Milvus if etcd service already exists.`,
		Export: true,
	}
	r.Path.Init(base.mgr)

	r.LRUCacheRatio = ParamItem{
		Key:          "rocksmq.lrucacheratio",
		DefaultValue: "0.06",
		Version:      "2.0.0",
		Doc:          "rocksdb cache memory ratio",
		Export:       true,
	}
	r.LRUCacheRatio.Init(base.mgr)

	r.PageSize = ParamItem{
		Key:          "rocksmq.rocksmqPageSize",
		DefaultValue: strconv.FormatInt(64<<20, 10),
		Version:      "2.0.0",
		Doc:          "The maximum size of messages in each page in RocksMQ. Messages in RocksMQ are checked and cleared (when expired) in batch based on this parameters. Unit: Byte.",
		Export:       true,
	}
	r.PageSize.Init(base.mgr)

	r.RetentionTimeInMinutes = ParamItem{
		Key:          "rocksmq.retentionTimeInMinutes",
		DefaultValue: "4320",
		Version:      "2.0.0",
		Doc:          "The maximum retention time of acked messages in RocksMQ. Acked messages in RocksMQ are retained for the specified period of time and then cleared. Unit: Minute.",
		Export:       true,
	}
	r.RetentionTimeInMinutes.Init(base.mgr)

	r.RetentionSizeInMB = ParamItem{
		Key:          "rocksmq.retentionSizeInMB",
		DefaultValue: "7200",
		Version:      "2.0.0",
		Doc:          "The maximum retention size of acked messages of each topic in RocksMQ. Acked messages in each topic are cleared if their size exceed this parameter. Unit: MB.",
		Export:       true,
	}
	r.RetentionSizeInMB.Init(base.mgr)

	r.CompactionInterval = ParamItem{
		Key:          "rocksmq.compactionInterval",
		DefaultValue: "86400",
		Version:      "2.0.0",
		Doc:          "Time interval to trigger rocksdb compaction to remove deleted data. Unit: Second",
		Export:       true,
	}
	r.CompactionInterval.Init(base.mgr)

	r.TickerTimeInSeconds = ParamItem{
		Key:          "rocksmq.timtickerInterval",
		DefaultValue: "600",
		Version:      "2.2.2",
	}
	r.TickerTimeInSeconds.Init(base.mgr)

	r.CompressionTypes = ParamItem{
		Key:          "rocksmq.compressionTypes",
		DefaultValue: "0,0,7,7,7",
		Version:      "2.2.12",
		Doc:          "compaction compression type, only support use 0,7. 0 means not compress, 7 will use zstd. Length of types means num of rocksdb level.",
		Export:       true,
	}
	r.CompressionTypes.Init(base.mgr)
}

// /////////////////////////////////////////////////////////////////////////////
// --- minio ---
type MinioConfig struct {
	Address            ParamItem `refreshable:"false"`
	Port               ParamItem `refreshable:"false"`
	AccessKeyID        ParamItem `refreshable:"false"`
	SecretAccessKey    ParamItem `refreshable:"false"`
	UseSSL             ParamItem `refreshable:"false"`
	SslCACert          ParamItem `refreshable:"false"`
	SslTLSMinVersion   ParamItem `refreshable:"false"`
	BucketName         ParamItem `refreshable:"false"`
	RootPath           ParamItem `refreshable:"false"`
	UseIAM             ParamItem `refreshable:"false"`
	CloudProvider      ParamItem `refreshable:"false"`
	GcpCredentialJSON  ParamItem `refreshable:"false"`
	IAMEndpoint        ParamItem `refreshable:"false"`
	LogLevel           ParamItem `refreshable:"false"`
	Region             ParamItem `refreshable:"false"`
	UseVirtualHost     ParamItem `refreshable:"false"`
	RequestTimeoutMs   ParamItem `refreshable:"false"`
	MaxConnections     ParamItem `refreshable:"false"`
	CRTQueueSizes      ParamItem `refreshable:"false"`
	ListObjectsMaxKeys ParamItem `refreshable:"true"`
	UseCRC32C          ParamItem `refreshable:"false"`

	AzureForceFlatNamespace ParamItem `refreshable:"false"`

	MultipartCopyThreshold    ParamItem `refreshable:"true"`
	MultipartCopyPartSize     ParamItem `refreshable:"true"`
	DisableAWSChunkedEncoding ParamItem `refreshable:"false"`
}

func (p *MinioConfig) Init(base *BaseTable) {
	p.Port = ParamItem{
		Key:          "minio.port",
		DefaultValue: "9000",
		Version:      "2.0.0",
		Doc:          "Port of MinIO or S3 service.",
		PanicIfEmpty: true,
		Export:       true,
		Sensitivity:  Sensitive,
	}
	p.Port.Init(base.mgr)

	p.Address = ParamItem{
		Key:          "minio.address",
		DefaultValue: "",
		Version:      "2.0.0",
		Formatter: func(addr string) string {
			if addr == "" {
				return ""
			}
			if strings.Contains(addr, ":") {
				return addr
			}
			port, _ := p.Port.get()
			return addr + ":" + port
		},
		Doc: `IP address of MinIO or S3 service.
Environment variable: MINIO_ADDRESS
minio.address and minio.port together generate the valid access to MinIO or S3 service.
MinIO preferentially acquires the valid IP address from the environment variable MINIO_ADDRESS when Milvus is started.
Default value applies when MinIO or S3 is running on the same network with Milvus.`,
		Export:      true,
		Sensitivity: Sensitive,
	}
	p.Address.Init(base.mgr)

	p.AccessKeyID = ParamItem{
		Key:          "minio.accessKeyID",
		Version:      "2.0.0",
		DefaultValue: "minioadmin",
		PanicIfEmpty: false, // tmp fix, need to be conditional
		Doc: `Access key ID that MinIO or S3 issues to user for authorized access.
Environment variable: MINIO_ACCESS_KEY_ID or minio.accessKeyID
minio.accessKeyID and minio.secretAccessKey together are used for identity authentication to access the MinIO or S3 service.
This configuration must be set identical to the environment variable MINIO_ACCESS_KEY_ID, which is necessary for starting MinIO or S3.
The default value applies to MinIO or S3 service that started with the default docker-compose.yml file.`,
		Export:      true,
		Sensitivity: Sensitive,
	}
	p.AccessKeyID.Init(base.mgr)

	p.SecretAccessKey = ParamItem{
		Key:          "minio.secretAccessKey",
		Version:      "2.0.0",
		DefaultValue: "minioadmin",
		PanicIfEmpty: false, // tmp fix, need to be conditional
		Doc: `Secret key used to encrypt the signature string and verify the signature string on server. It must be kept strictly confidential and accessible only to the MinIO or S3 server and users.
Environment variable: MINIO_SECRET_ACCESS_KEY or minio.secretAccessKey
minio.accessKeyID and minio.secretAccessKey together are used for identity authentication to access the MinIO or S3 service.
This configuration must be set identical to the environment variable MINIO_SECRET_ACCESS_KEY, which is necessary for starting MinIO or S3.
The default value applies to MinIO or S3 service that started with the default docker-compose.yml file.`,
		Export:      true,
		Sensitivity: Sensitive,
	}
	p.SecretAccessKey.Init(base.mgr)

	p.UseSSL = ParamItem{
		Key:          "minio.useSSL",
		Sensitivity:  Sensitive,
		Version:      "2.0.0",
		DefaultValue: "false",
		PanicIfEmpty: true,
		Doc:          "Switch value to control if to access the MinIO or S3 service through SSL.",
		Export:       true,
	}
	p.UseSSL.Init(base.mgr)

	p.DisableAWSChunkedEncoding = ParamItem{
		Key:          "minio.disableAWSChunkedEncoding",
		Sensitivity:  Sensitive,
		Version:      "2.6.20",
		DefaultValue: "false",
		Doc: `When enabled, PutObject requests use UNSIGNED-PAYLOAD to support S3-compatible endpoints that are incompatible with AWS chunked encoding.
HTTPS is recommended because payload integrity is then protected by TLS rather than a signed payload hash.`,
		Export: false,
	}
	p.DisableAWSChunkedEncoding.Init(base.mgr)

	p.SslCACert = ParamItem{
		Key:          "minio.ssl.tlsCACert",
		Sensitivity:  Sensitive,
		Version:      "2.3.12",
		DefaultValue: "",
		Doc:          "path to your CACert file",
		Export:       true,
	}
	p.SslCACert.Init(base.mgr)

	p.SslTLSMinVersion = ParamItem{
		Key:          "minio.ssl.tlsMinVersion",
		Sensitivity:  Sensitive,
		DefaultValue: "default",
		Version:      "2.6.11",
		Doc: `TLS minimum version for MinIO/S3 SSL connections.
Optional values: "default", "1.0", "1.1", "1.2", "1.3".
When set to "default", the SDK/runtime default is used (typically TLS 1.2).
We recommend using version 1.2 and above.`,
		Export: true,
	}
	p.SslTLSMinVersion.Init(base.mgr)

	p.BucketName = ParamItem{
		Key:          "minio.bucketName",
		Version:      "2.0.0",
		DefaultValue: "a-bucket",
		PanicIfEmpty: true,
		Doc: `Name of the bucket where Milvus stores data in MinIO or S3.
Milvus 2.0.0 does not support storing data in multiple buckets.
Bucket with this name will be created if it does not exist. If the bucket already exists and is accessible, it will be used directly. Otherwise, there will be an error.
To share an MinIO instance among multiple Milvus instances, consider changing this to a different value for each Milvus instance before you start them. For details, see Operation FAQs.
The data will be stored in the local Docker if Docker is used to start the MinIO service locally. Ensure that there is sufficient storage space.
A bucket name is globally unique in one MinIO or S3 instance.`,
		Export:      true,
		Sensitivity: Sensitive,
	}
	p.BucketName.Init(base.mgr)

	p.RootPath = ParamItem{
		Key:     "minio.rootPath",
		Version: "2.0.0",
		Formatter: func(rootPath string) string {
			if rootPath == "" {
				return ""
			}
			rootPath = strings.TrimLeft(rootPath, "/")
			return path.Clean(rootPath)
		},
		PanicIfEmpty: false,
		Doc: `Root prefix of the key to where Milvus stores data in MinIO or S3.
It is recommended to change this parameter before starting Milvus for the first time.
To share an MinIO instance among multiple Milvus instances, consider changing this to a different value for each Milvus instance before you start them. For details, see Operation FAQs.
Set an easy-to-identify root key prefix for Milvus if etcd service already exists.
Changing this for an already running Milvus instance may result in failures to read legacy data.`,
		Export:      true,
		Sensitivity: Sensitive,
	}
	p.RootPath.Init(base.mgr)

	p.UseIAM = ParamItem{
		Key:          "minio.useIAM",
		Sensitivity:  Sensitive,
		DefaultValue: DefaultMinioUseIAM,
		Version:      "2.0.0",
		Doc: `Whether to useIAM role to access S3/GCS instead of access/secret keys
For more information, refer to
aws: https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_use.html
gcp: https://cloud.google.com/storage/docs/access-control/iam
aliyun (ack): https://www.alibabacloud.com/help/en/container-service-for-kubernetes/latest/use-rrsa-to-enforce-access-control
aliyun (ecs): https://www.alibabacloud.com/help/en/elastic-compute-service/latest/attach-an-instance-ram-role`,
		Export: true,
	}
	p.UseIAM.Init(base.mgr)

	p.CloudProvider = ParamItem{
		Key:          "minio.cloudProvider",
		Sensitivity:  Sensitive,
		DefaultValue: DefaultMinioCloudProvider,
		Version:      "2.4.1",
		Doc: `Cloud Provider of S3. Supports: "aws", "gcp", "aliyun".
You can use "aws" for other cloud provider supports S3 API with signature v4, e.g.: minio
You can use "gcp" for other cloud provider supports S3 API with signature v2
You can use "aliyun" for other cloud provider uses virtual host style bucket
The legacy "gcpnative" provider is not supported by C++ storage.
When useIAM enabled, only "aws", "gcp", "aliyun" is supported for now`,
		Export: true,
	}
	p.CloudProvider.Init(base.mgr)

	p.GcpCredentialJSON = ParamItem{
		Key:          "minio.gcpCredentialJSON",
		Version:      "2.4.1",
		DefaultValue: "",
		Doc: `The JSON content contains the gcs service account credentials.
Used only for the "gcpnative" cloud provider.`,
		Export:      true,
		Sensitivity: Sensitive,
	}
	p.GcpCredentialJSON.Init(base.mgr)

	p.IAMEndpoint = ParamItem{
		Key:          "minio.iamEndpoint",
		DefaultValue: DefaultMinioIAMEndpoint,
		Version:      "2.0.0",
		Doc: `Custom endpoint for fetch IAM role credentials. when useIAM is true & cloudProvider is "aws".
Leave it empty if you want to use AWS default endpoint`,
		Export:      true,
		Sensitivity: Sensitive,
	}
	p.IAMEndpoint.Init(base.mgr)
	p.LogLevel = ParamItem{
		Key:          "minio.logLevel",
		DefaultValue: DefaultMinioLogLevel,
		Version:      "2.3.0",
		Doc:          `Log level for aws sdk log. Supported level:  off, fatal, error, warn, info, debug, trace`,
		Export:       true,
	}
	p.LogLevel.Init(base.mgr)
	p.Region = ParamItem{
		Key:          "minio.region",
		Sensitivity:  Sensitive,
		DefaultValue: DefaultMinioRegion,
		Version:      "2.3.0",
		Doc:          `Specify minio storage system location region`,
		Export:       true,
	}
	p.Region.Init(base.mgr)

	p.UseVirtualHost = ParamItem{
		Key:          "minio.useVirtualHost",
		Sensitivity:  Sensitive,
		Version:      "2.3.0",
		DefaultValue: DefaultMinioUseVirtualHost,
		PanicIfEmpty: false,
		Doc:          "Whether use virtual host mode for bucket. WARNING: For Aliyun OSS and Tencent COS, this parameter is useless and is set to true by default",
		Export:       true,
	}
	p.UseVirtualHost.Init(base.mgr)

	p.RequestTimeoutMs = ParamItem{
		Key:          "minio.requestTimeoutMs",
		Version:      "2.3.2",
		DefaultValue: DefaultMinioRequestTimeout,
		Doc:          "minio timeout for request time in milliseconds",
		Export:       true,
	}
	p.RequestTimeoutMs.Init(base.mgr)

	p.MaxConnections = ParamItem{
		Key:          "minio.maxConnections",
		Version:      "2.6.6",
		DefaultValue: DefaultMinioMaxConnections,
		Doc:          `Maximum concurrent HTTP connections to object storage. The limit applies to the storage connections used by Segcore reads (loaded data accessed through the storage client), compaction jobs, and other jobs that carry a storage configuration — not to every HTTP request issued by Milvus. Raise it when query latency is dominated by connection queuing against busy object storage; lower it to bound the request rate a node sends to the storage service. Requires restart.`,
		Export:       true,
	}
	p.MaxConnections.Init(base.mgr)

	p.CRTQueueSizes = ParamItem{
		Key:          "minio.crt_queue_sizes",
		FallbackKeys: []string{"minio.crt_queues_size"},
		Version:      "3.0.0",
		DefaultValue: "250",
		Doc:          `S3 CRT queue sizes for the Segcore-side (C++) storage client, converted to the SDK throughput target as value * 0.4 Gbps. This bounds the throughput target of the CRT-based client, not its connection count (see minio.maxConnections). Requires restart.`,
		Forbidden:    true, // Keep Go filesystem cache keys aligned with the C++ startup value.
		Export:       true,
	}
	p.CRTQueueSizes.Init(base.mgr)

	p.ListObjectsMaxKeys = ParamItem{
		Key:          "minio.listObjectsMaxKeys",
		Version:      "2.4.1",
		DefaultValue: "0",
		Doc: `The maximum number of objects requested per batch in minio ListObjects rpc, 
0 means using oss client by default, decrease these configuration if ListObjects timeout`,
		Export: true,
	}
	p.ListObjectsMaxKeys.Init(base.mgr)

	p.MultipartCopyThreshold = ParamItem{
		Key:          "minio.multipartCopyThreshold",
		Version:      "3.0.3",
		DefaultValue: "1073741824",
		Doc: "Object size threshold in bytes for switching from a single CopyObject request to multipart copy. " +
			"Objects at or above the threshold use multipart copy (minimum 10 MiB). Default is 1 GiB (1073741824 bytes). " +
			"Must be a positive integer; invalid values fall back to the default. " +
			"Single CopyObject requests remain capped at 5 GiB regardless of this threshold. " +
			"Changes apply to subsequent copies, not copies already in progress. " +
			"Does not apply to GCP or Azure.",
		Formatter: func(v string) string {
			size, err := strconv.ParseInt(v, 10, 64)
			if err != nil || size <= 0 {
				return "1073741824"
			}
			return v
		},
		Export: true,
	}
	p.MultipartCopyThreshold.Init(base.mgr)

	p.MultipartCopyPartSize = ParamItem{
		Key:          "minio.multipartCopyPartSize",
		Version:      "3.0.7",
		DefaultValue: "10485760",
		Doc: "Target part size in bytes for S3 multipart copy. Default is 10 MiB (10485760 bytes). " +
			"Valid range is 10 MiB to 5 GiB; invalid values fall back to the default. " +
			"Larger objects automatically use larger parts to stay within 10000 parts. " +
			"Changes apply to subsequent copies, not copies already in progress. Does not apply to GCP or Azure.",
		Formatter: func(v string) string {
			size, err := strconv.ParseInt(v, 10, 64)
			if err != nil || size < 10*1024*1024 || size > 5*1024*1024*1024 {
				return "10485760"
			}
			return v
		},
		Export: false,
	}
	p.MultipartCopyPartSize.Init(base.mgr)

	p.UseCRC32C = ParamItem{
		Key:          "minio.ssl.useCRC32C",
		Version:      "2.6.11",
		DefaultValue: "false",
		Doc:          "Whether to use CRC32C checksum for data integrity validation on MinIO/S3 PutObject requests.",
		Export:       true,
	}
	p.UseCRC32C.Init(base.mgr)

	p.AzureForceFlatNamespace = ParamItem{
		Key:          "minio.azure.forceFlatNamespace",
		Version:      "3.0.8",
		DefaultValue: "false",
		Doc: "Azure only. Treat storage accounts as flat namespace accounts (Hierarchical Namespace disabled) " +
			"without checking, so Milvus uses only the Blob endpoint and never calls the DFS endpoint " +
			"(<account>.dfs.core.windows.net). It applies to every Azure account Milvus accesses, including " +
			"external tables. Enable it when the DFS endpoint is not reachable, for example with a private " +
			"endpoint only for blob. Do not enable it for storage accounts with Hierarchical Namespace. " +
			"Requires restart.",
		// C++ reads it once at startup (InitStorageRuntime); freeze it so the Go
		// builders cannot see a different runtime value.
		Forbidden: true,
		Export:    true,
	}
	p.AzureForceFlatNamespace.Init(base.mgr)
}

// profile config
type ProfileConfig struct {
	PprofPath ParamItem `refreshable:"false"`
}

func (p *ProfileConfig) Init(base *BaseTable) {
	var storage LocalStorageConfig
	storage.Init(base)
	p.init(base, &storage)
}

func (p *ProfileConfig) init(base *BaseTable, storage *LocalStorageConfig) {
	p.PprofPath = ParamItem{
		Key:          "profile.pprof.path",
		Version:      "2.5.5",
		DefaultValue: "",
		Doc:          "The folder that storing pprof files, by default will use localStoragePath/pprof",
		Formatter: func(v string) string {
			if len(v) == 0 {
				return path.Join(storage.startupPath(), "pprof")
			}
			return v
		},
		Export: true,
	}
	p.PprofPath.Init(base.mgr)
}
