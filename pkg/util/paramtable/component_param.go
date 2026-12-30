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
	"fmt"
	"math"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/blang/semver/v4"
	"github.com/shirou/gopsutil/v4/disk"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/fips"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	// DefaultIndexSliceSize defines the default slice size of index file when serializing.
	DefaultIndexSliceSize = 16
	// defaultSortReadConcurrencyCap caps dataNode.compaction.sortReadConcurrency
	// when it is derived from the CPU count: each chunk read at once keeps one
	// read round of raw bytes resident, which by default is the whole chunk, and
	// 8 chunks already keep far more requests queued than arrow's IO pool serves
	// at a time.
	defaultSortReadConcurrencyCap = 8
	// Load admission defaults apply only when async loading is enabled and the
	// corresponding parameter is absent. Explicit values, including 0, win.
	DefaultLoadTransientBudgetBytes       = 2 * 1024 * 1024 * 1024
	DefaultLoadAdmissionSlotsPerCPU       = 20
	DefaultJSONStatsBuildMaxInflightBytes = 512 * 1024 * 1024
	// DefaultLoadFieldDataReadWindowSizeBytes is the default threshold
	// for a Storage V3 field-data async read window.
	DefaultLoadFieldDataReadWindowSizeBytes    = 16 * 1024 * 1024
	DefaultGracefulTime                        = 60000 // ms
	DefaultGracefulStopTimeout                 = 1800  // s, for node
	DefaultProxyGracefulStopTimeout            = 30    // s，for proxy
	DefaultCoordGracefulStopTimeout            = 5     // s，for coord
	DefaultHighPriorityThreadCoreCoefficient   = 10
	DefaultMiddlePriorityThreadCoreCoefficient = 5
	DefaultLowPriorityThreadCoreCoefficient    = 1
	DefaultThreadPoolMaxThreadsSize            = 16
	DefaultStorageIopsInitialRate              = uint32(2000)
	DefaultStorageIopsMaxRate                  = uint32(5000)

	DefaultSessionTTL        = 15 // s
	DefaultSessionRetryTimes = 30

	// DefaultMaxMembershipFilterPlanSize is the request-wide budget for the
	// aggregate serialized size of membership-filter-bearing plans and estimated decoded
	// size of Roaring filters. The serialized and decoded totals are checked
	// independently. It is deliberately below the default 256 MiB proxy gRPC
	// client send limit so the rest of the internal request retains headroom.
	DefaultMaxMembershipFilterPlanSize = 128 * 1024 * 1024

	DefaultMaxDegree                     = 56
	DefaultSearchListSize                = 100
	DefaultPQCodeBudgetGBRatio           = 0.125
	DefaultBuildNumThreadsRatio          = 1.0
	DefaultSearchCacheBudgetGBRatio      = 0.10
	DefaultLoadNumThreadRatio            = 8.0
	DefaultBeamWidthRatio                = 4.0
	MaxClusterIDBits                     = 3
	defaultTakeForOutputResultCountLimit = "1000000"
)

// ComponentParam is used to quickly and easily access all components' configurations.
type ComponentParam struct {
	ServiceParam
	once      sync.Once
	baseTable *BaseTable

	// versionGates drives the version-gated config items (e.g. write-before
	// function materialization). It is created and started by the MixCoord
	// role after the role has been set; see StartVersionGateSwitcher.
	versionGates *confirmator

	CommonCfg       commonConfig
	QuotaConfig     quotaConfig
	AutoIndexConfig AutoIndexConfig
	GpuConfig       gpuConfig
	TraceCfg        traceConfig
	HolmesCfg       holmesConfig

	MixCoordCfg    mixCoordConfig
	RootCoordCfg   rootCoordConfig
	ProxyCfg       proxyConfig
	QueryCoordCfg  queryCoordConfig
	QueryNodeCfg   queryNodeConfig
	DataCoordCfg   dataCoordConfig
	DataNodeCfg    dataNodeConfig
	KnowhereConfig knowhereConfig
	HTTPCfg        httpConfig
	LogCfg         logConfig
	RoleCfg        roleConfig
	RbacConfig     rbacConfig
	StreamingCfg   streamingConfig
	QueryViewCfg   queryViewConfig
	FunctionCfg    functionConfig
	CredentialCfg  credentialConfig

	InternalTLSCfg InternalTLSConfig

	RootCoordGrpcServerCfg     GrpcServerConfig
	ProxyGrpcServerCfg         GrpcServerConfig
	QueryCoordGrpcServerCfg    GrpcServerConfig
	QueryNodeGrpcServerCfg     GrpcServerConfig
	DataCoordGrpcServerCfg     GrpcServerConfig
	DataNodeGrpcServerCfg      GrpcServerConfig
	StreamingNodeGrpcServerCfg GrpcServerConfig

	RootCoordGrpcClientCfg      GrpcClientConfig
	ProxyGrpcClientCfg          GrpcClientConfig
	QueryCoordGrpcClientCfg     GrpcClientConfig
	QueryNodeGrpcClientCfg      GrpcClientConfig
	DataCoordGrpcClientCfg      GrpcClientConfig
	DataNodeGrpcClientCfg       GrpcClientConfig
	StreamingCoordGrpcClientCfg GrpcClientConfig
	StreamingNodeGrpcClientCfg  GrpcClientConfig
	IntegrationTestCfg          integrationTestConfig
}

// Init initialize once
func (p *ComponentParam) Init(bt *BaseTable) {
	p.once.Do(func() {
		p.init(bt)
	})
}

// NewComponentParamForConfigGeneration collects parameter definitions without
// creating the server's storage directory or measuring the build host's disk.
func NewComponentParamForConfigGeneration(bt *BaseTable) *ComponentParam {
	p := &ComponentParam{}
	p.QueryNodeCfg.skipDiskCapacityProbe = true
	p.Init(bt)
	return p
}

// init initialize the global param table

func (p *ComponentParam) init(bt *BaseTable) {
	p.baseTable = bt
	p.ServiceParam.init(bt)

	p.CommonCfg.init(bt)
	if fips.MaybeEnableOpenSSLFIPS() && !p.MinioCfg.UseCRC32C.GetAsBool() {
		mlog.Warn(context.TODO(), "FIPS mode requires CRC32C checksum for S3 PutObject requests; override minio.ssl.useCRC32C to true at runtime")
		p.MinioCfg.UseCRC32C.SwapTempValue("true")
	}
	p.QuotaConfig.init(bt)
	p.AutoIndexConfig.init(bt)
	p.TraceCfg.init(bt)
	p.HolmesCfg.init(bt)

	p.RootCoordCfg.init(bt)
	p.MixCoordCfg.init(bt)
	p.ProxyCfg.init(bt)
	p.QueryCoordCfg.init(bt)
	p.QueryNodeCfg.init(bt, &p.LocalStorageCfg)
	p.DataCoordCfg.init(bt)
	p.CommonCfg.UseLoonFFI = ParamItem{
		Key:          "common.storage.useLoonFFI",
		Version:      "2.6.7",
		DefaultValue: "true",
		Export:       true,
		Doc:          `Whether to use Storage V3 for new writes and compaction output. This parameter is refreshable.`,
	}
	p.CommonCfg.UseLoonFFI.Init(bt.mgr)
	p.DataNodeCfg.init(bt)
	p.StreamingCfg.init(bt)
	p.QueryViewCfg.init(bt)
	p.HTTPCfg.init(bt)
	p.LogCfg.init(bt)
	p.RoleCfg.init(bt)
	p.RbacConfig.init(bt)
	p.GpuConfig.init(bt)
	p.KnowhereConfig.init(bt)
	p.FunctionCfg.init(bt, p.LocalStorageCfg.Path.GetValue())
	p.CredentialCfg.init(bt)

	p.InternalTLSCfg.Init(bt)

	p.RootCoordGrpcServerCfg.Init("rootCoord", bt)
	p.ProxyGrpcServerCfg.Init("proxy", bt)
	p.ProxyGrpcServerCfg.InternalPort.Export = true
	p.QueryCoordGrpcServerCfg.Init("queryCoord", bt)
	p.QueryNodeGrpcServerCfg.Init("queryNode", bt)
	p.DataCoordGrpcServerCfg.Init("dataCoord", bt)
	p.DataNodeGrpcServerCfg.Init("dataNode", bt)
	p.StreamingNodeGrpcServerCfg.Init("streamingNode", bt)

	p.RootCoordGrpcClientCfg.Init("rootCoord", bt)
	p.ProxyGrpcClientCfg.Init("proxy", bt)
	p.QueryCoordGrpcClientCfg.Init("queryCoord", bt)
	p.QueryNodeGrpcClientCfg.Init("queryNode", bt)
	p.DataCoordGrpcClientCfg.Init("dataCoord", bt)
	p.DataNodeGrpcClientCfg.Init("dataNode", bt)
	p.StreamingCoordGrpcClientCfg.Init("streamingCoord", bt)
	p.StreamingNodeGrpcClientCfg.Init("streamingNode", bt)

	p.IntegrationTestCfg.init(bt)
}

// versionGateItems returns every version-gated config item of the param table.
// Gate registration follows paramtable initialization: a single confirmator
// (a paramtable-level capability) drives all of them together.
func (p *ComponentParam) versionGateItems() []*ParamItem {
	return []*ParamItem{
		&p.FunctionCfg.EnableWriteBeforeMaterialization,
		&p.DataCoordCfg.EnableImportV3,
		&p.DataCoordCfg.ImportEnableIDRangeMsg,
		&p.DataCoordCfg.EnableArraySortIndex,
	}
}

// startVersionGateSwitcherOnce guards the one-shot global version-gate
// switcher: only the MixCoord role calls StartVersionGateSwitcher, but the
// once keeps the driving logic idempotent however it is reached.
var startVersionGateSwitcherOnce sync.Once

// StartVersionGateSwitcher drives every version-gated config item of the
// process, exactly once. It is only called by the MixCoord role (the single
// coordinator per cluster) after the role has been set; other roles observe
// the flipped config value through the regular config refresh. Embedded-etcd
// deployments are single-process (service_param.go enforces "embedded etcd
// can not be used under distributed mode"): the local process is the whole
// cluster, so when the local version already satisfies a gate there is
// nothing to coordinate across nodes — resolve the gate directly and skip the
// confirmator (there is no usable etcd client anyway). Otherwise the cluster
// confirmator is created and started; it runs in the background and stops
// itself once every gate is resolved. It is a no-op when remote config is
// skipped (e.g. tests) or there is no usable etcd.
func StartVersionGateSwitcher() {
	startVersionGateSwitcherOnce.Do(func() {
		Get().startVersionGates()
	})
}

// startVersionGates implements StartVersionGateSwitcher on a param table.
func (p *ComponentParam) startVersionGates() {
	if p == nil || p.baseTable == nil || p.baseTable.config.skipRemote {
		return
	}
	if p.EtcdCfg.UseEmbedEtcd.GetAsBool() {
		for _, item := range p.versionGateItems() {
			if item == nil || item.VersionGateSwitcher == nil {
				continue
			}
			gv, err := semver.Parse(item.VersionGateSwitcher.GateVersion)
			if err != nil {
				// Validate() at Init already rejected malformed versions; on any
				// residual parse issue keep the gate unresolved (PreSwitchValue).
				continue
			}
			if common.Version.GE(gv) {
				item.VersionGateSwitcher.localSatisfied = true
				// GetAs* accessors short-circuit on the value cache, which is
				// keyed by config key only and is blind to the runtime
				// localSatisfied hint, so evict the cached entry to make the
				// resolved value observable immediately.
				p.baseTable.mgr.EvictCachedValue(item.Key)
				mlog.Info(context.TODO(), "version gate: embedded-etcd deployment, local version satisfies the gate",
					mlog.String("key", item.Key), mlog.String("localVersion", common.Version.String()),
					mlog.String("gateVersion", item.VersionGateSwitcher.GateVersion))
			}
		}
		return
	}
	// The confirmator shares the etcd client created for the config etcd
	// source: when remote config is disabled or there is no usable etcd, no
	// client exists and there is nothing to confirm against.
	if p.baseTable.etcdClient == nil {
		return
	}
	vg, err := recoverConfirmator(p.baseTable.etcdClient,
		p.EtcdCfg.MetaRootPath.GetValue(), p.EtcdCfg.RootPath.GetValue(), p.versionGateItems())
	if err != nil {
		mlog.Warn(context.TODO(), "recover version gate confirmator failed", mlog.Err(err))
		return
	}
	p.versionGates = vg
}

func (p *ComponentParam) GetComponentConfigurations(componentName string, sub string) map[string]string {
	allownPrefixs := append(globalConfigPrefixs(), componentName+".")
	return p.baseTable.mgr.ProjectBy(config.WithSubstr(sub), config.WithOneOfPrefixs(allownPrefixs...))
}

func (p *ComponentParam) GetAll() map[string]string {
	return p.baseTable.mgr.ProjectConfigs()
}

func (p *ComponentParam) GetConfigsView() map[string]string {
	return p.baseTable.mgr.GetConfigsView()
}

func (p *ComponentParam) Watch(key string, watcher config.EventHandler) {
	p.baseTable.mgr.Dispatcher.Register(key, watcher)
}

func (p *ComponentParam) WatchKeyPrefix(keyPrefix string, watcher config.EventHandler) {
	p.baseTable.mgr.Dispatcher.RegisterForKeyPrefix(keyPrefix, watcher)
}

func (p *ComponentParam) Unwatch(key string, watcher config.EventHandler) {
	p.baseTable.mgr.Dispatcher.Unregister(key, watcher)
}

// FOR TEST

// clean all config event in dispatcher
func (p *ComponentParam) CleanEvent() {
	p.baseTable.mgr.Dispatcher.Clean()
}

// /////////////////////////////////////////////////////////////////////////////
// --- common ---

type commonConfig struct {
	ClusterPrefix ParamItem `refreshable:"false"`

	CloudClusterID    ParamItem `refreshable:"false"`
	CloudInstanceType ParamItem `refreshable:"false"`
	CloudClassType    ParamItem `refreshable:"false"`

	RootCoordTimeTick   ParamItem `refreshable:"true"`
	RootCoordStatistics ParamItem `refreshable:"true"`
	RootCoordDml        ParamItem `refreshable:"false"`

	QueryCoordTimeTick ParamItem `refreshable:"true"`

	// Deprecated
	DataCoordTimeTick     ParamItem `refreshable:"false"`
	DataCoordSegmentInfo  ParamItem `refreshable:"true"`
	DataCoordSubName      ParamItem `refreshable:"false"`
	DataCoordWatchSubPath ParamItem `refreshable:"false"`
	DataNodeSubName       ParamItem `refreshable:"false"`

	DefaultPartitionName ParamItem `refreshable:"false"`
	DefaultIndexName     ParamItem `refreshable:"true"`

	IndexSliceSize                      ParamItem `refreshable:"false"`
	HighPriorityThreadCoreCoefficient   ParamItem `refreshable:"true"`
	MiddlePriorityThreadCoreCoefficient ParamItem `refreshable:"true"`
	LowPriorityThreadCoreCoefficient    ParamItem `refreshable:"true"`
	ThreadPoolMaxThreadsSize            ParamItem `refreshable:"true"`
	CGOFutureReadyNotifierEnabled       ParamItem `refreshable:"true"`
	EnableMaterializedView              ParamItem `refreshable:"false"`
	BuildIndexThreadPoolRatio           ParamItem `refreshable:"false"`
	MaxDegree                           ParamItem `refreshable:"true"`
	SearchListSize                      ParamItem `refreshable:"true"`
	PQCodeBudgetGBRatio                 ParamItem `refreshable:"true"`
	BuildNumThreadsRatio                ParamItem `refreshable:"true"`
	SearchCacheBudgetGBRatio            ParamItem `refreshable:"true"`
	LoadNumThreadRatio                  ParamItem `refreshable:"true"`
	BeamWidthRatio                      ParamItem `refreshable:"true"`
	GracefulTime                        ParamItem `refreshable:"true"`
	GracefulStopTimeout                 ParamItem `refreshable:"true"`
	// Not refreshable: this flag decides the row-group -> cell packing of
	// loaded segments; flipping it at runtime would let a reloaded column's
	// cell layout diverge from what in-flight queries cached. Requires restart.
	ParquetStatsSkipIndex ParamItem `refreshable:"false"`

	StorageType ParamItem `refreshable:"false"`

	ArrowCPUThreadPoolCoefficient       ParamItem `refreshable:"false"`
	ArrowCPUThreadPoolMaxCapacity       ParamItem `refreshable:"false"`
	ArrowIOThreadPoolCoefficient        ParamItem `refreshable:"false"`
	DataNodeIOThreadPoolCoefficient     ParamItem `refreshable:"false"`
	ArrowIOThreadPoolMaxCapacity        ParamItem `refreshable:"false"`
	ArrowReaderHoleSizeLimitBytes       ParamItem `refreshable:"true"`
	ArrowReaderRangeSizeLimitBytes      ParamItem `refreshable:"true"`
	StorageReaderThreadPoolSize         ParamItem `refreshable:"true"`
	DataNodeReaderThreadPoolCoefficient ParamItem `refreshable:"false"`
	ReadBatchCount                      ParamItem `refreshable:"false"`
	WriteBufferCoefficient              ParamItem `refreshable:"false"`
	WriterMemorySizeInMB                ParamItem `refreshable:"false"`
	ManifestTransactionRetryLimit       ParamItem `refreshable:"true"`
	ManifestFFIConcurrency              ParamItem `refreshable:"false"`
	SimdType                            ParamItem `refreshable:"false"`

	AuthorizationEnabled        ParamItem `refreshable:"false"`
	AdminAuthEnabled            ParamItem `refreshable:"true"`
	SuperUsers                  ParamItem `refreshable:"true"`
	DefaultRootPassword         ParamItem `refreshable:"false"`
	PasswordHashAlgorithm       ParamItem `refreshable:"true"`
	RootShouldBindRole          ParamItem `refreshable:"true"`
	EnablePublicPrivilege       ParamItem `refreshable:"false"`
	FeatureUsageEnabled         ParamItem `refreshable:"false"`
	FeatureUsageCountersEnabled ParamItem `refreshable:"false"`

	ClusterName ParamItem `refreshable:"false"`

	SessionTTL        ParamItem `refreshable:"false"`
	SessionRetryTimes ParamItem `refreshable:"false"`

	PreCreatedTopicEnabled ParamItem `refreshable:"true"`
	TopicNames             ParamItem `refreshable:"true"`
	TimeTicker             ParamItem `refreshable:"true"`

	JSONMaxLength         ParamItem `refreshable:"false"`
	VarCharLengthAvg      ParamItem `refreshable:"true"`
	DynamicFieldLengthAvg ParamItem `refreshable:"true"`
	SparseFloatVectorSize ParamItem `refreshable:"true"`

	MetricsPort                ParamItem `refreshable:"false"`
	CollectionLevelMetricsMode ParamItem `refreshable:"false"`

	// lock related params
	MaxWLockConditionalWaitTime ParamItem `refreshable:"true"`

	// storage v2
	Stv2SplitSystemColumn                ParamItem `refreshable:"true"`
	Stv2SystemColumnIncludePK            ParamItem `refreshable:"true"`
	Stv2SystemColumnIncludePartitionKey  ParamItem `refreshable:"true"`
	Stv2SystemColumnIncludeClusteringKey ParamItem `refreshable:"true"`
	Stv2SplitByAvgSize                   ParamItem `refreshable:"true"`
	Stv2SplitAvgSizeThreshold            ParamItem `refreshable:"true"`
	UseLoonFFI                           ParamItem `refreshable:"true"`
	EnableCollectionWithoutVector        ParamItem `refreshable:"true"`

	CredentialBrokerAllowedEndpoints    ParamItem `refreshable:"false"`
	AllowExternalTableServerIdentity    ParamItem `refreshable:"false"`
	credentialBrokerPolicy              *specutil.BrokerPolicy
	StoragePathPrefix                   ParamItem `refreshable:"false"`
	StorageParquetReaderBackend         ParamItem `refreshable:"false"`
	StorageZstdConcurrency              ParamItem `refreshable:"false"`
	StorageReadRetryAttempts            ParamItem `refreshable:"true"`
	StorageIopsInitialRate              ParamItem `refreshable:"false"`
	StorageIopsMaxRate                  ParamItem `refreshable:"false"`
	StorageTalonMode                    ParamItem `refreshable:"false"`
	StorageTalonEnabledStages           ParamItem `refreshable:"false"`
	StorageTalonEnableForExternalTable  ParamItem `refreshable:"false"`
	StorageTalonSmallReadThreshold      ParamItem `refreshable:"false"`
	StorageTalonCoordinator             ParamItem `refreshable:"false"`
	StorageTalonBlockSize               ParamItem `refreshable:"false"`
	StorageTalonMaxIdlePerAddr          ParamItem `refreshable:"false"`
	ExternalVectorPartialNullPolicy     ParamItem `refreshable:"false"`
	ExternalSparseConversionMemoryLimit ParamItem `refreshable:"false"`

	TraceLogMode              ParamItem `refreshable:"true"`
	BloomFilterEnabled        ParamItem `refreshable:"false"`
	VisibilityFilterEnabled   ParamItem `refreshable:"false"`
	BloomFilterSize           ParamItem `refreshable:"true"`
	BloomFilterType           ParamItem `refreshable:"true"`
	MaxBloomFalsePositive     ParamItem `refreshable:"true"`
	BloomFilterApplyBatchSize ParamItem `refreshable:"true"`
	PanicWhenPluginFail       ParamItem `refreshable:"false"`

	UsePartitionKeyAsClusteringKey ParamItem `refreshable:"true"`
	UseVectorAsClusteringKey       ParamItem `refreshable:"true"`
	// Deprecated: superseded by dataCoord.clusterIndex.*; retained for legacy config compatibility.
	EnableVectorClusteringKey ParamItem `refreshable:"true"`

	// GC
	GCEnabled         ParamItem `refreshable:"false"`
	GCHelperEnabled   ParamItem `refreshable:"false"`
	MaximumGOGCConfig ParamItem `refreshable:"false"`
	MinimumGOGCConfig ParamItem `refreshable:"false"`

	OverloadedMemoryThresholdPercentage ParamItem `refreshable:"false"`
	ReadOnlyPrivileges                  ParamItem `refreshable:"false"`
	ReadWritePrivileges                 ParamItem `refreshable:"false"`
	AdminPrivileges                     ParamItem `refreshable:"false"`

	// Local RPC enabled for milvus internal communication when mix or standalone mode.
	LocalRPCEnabled ParamItem `refreshable:"false"`

	InterfaceZeroCopyEnabled ParamItem `refreshable:"true"`

	PreferIPv6LocalIP ParamItem `refreshable:"false"`

	SyncTaskPoolReleaseTimeoutSeconds ParamItem `refreshable:"true"`
	NodeSchedulerMaxConcurrencyRatio  ParamItem `refreshable:"true"`

	EnableFastPB                      ParamItem `refreshable:"true"`
	EnabledOptimizeExpr               ParamItem `refreshable:"true"`
	EnableDriverPrefetch              ParamItem `refreshable:"true"`
	EnabledJSONKeyStats               ParamItem `refreshable:"true"`
	EnabledGrowingSegmentJSONKeyStats ParamItem `refreshable:"true"`

	EnableConfigParamTypeCheck ParamItem `refreshable:"true"`

	EnablePosixMode ParamItem `refreshable:"false"`

	UsingJSONStatsForQuery ParamItem `refreshable:"true"`
	ClusterID              ParamItem `refreshable:"false"`

	HybridSearchRequeryPolicy   ParamItem `refreshable:"true"`
	SearchRequeryPolicy         ParamItem `refreshable:"true"`
	QNFileResourceMode          ParamItem `refreshable:"false"`
	DNFileResourceMode          ParamItem `refreshable:"false"`
	ProxyFileResourceMode       ParamItem `refreshable:"false"`
	FileResourceAllowedPath     ParamItem `refreshable:"false"`
	FileResourceMaxFileSize     ParamItem `refreshable:"true"`
	FileResourceDownloadTimeout ParamItem `refreshable:"true"`
	FileResourceCacheTTL        ParamItem `refreshable:"false"`

	// group by
	PercentileBuckets  ParamItem `refreshable:"true"`
	PercentileMaxCells ParamItem `refreshable:"true"`
	GroupByMaxGroups   ParamItem `refreshable:"false"`
}

// TalonNamespace returns the cloud namespace shared by Talon reads and prewarming.
// An empty cluster ID selects Talon's default namespace.
func (p *commonConfig) TalonNamespace() string {
	clusterID := p.CloudClusterID.GetValue()
	if clusterID == "" {
		return ""
	}
	namespaceType := "others"
	switch {
	case p.CloudInstanceType.GetValue() == "VectorLake":
		namespaceType = "VectorLake"
	case p.CloudClassType.GetValue() == "Tiered":
		namespaceType = "Tiered"
	}
	caseMode := "meta"
	if p.StorageTalonEnabledStages.GetAsUint32() == common.TalonStagesAll {
		caseMode = "all"
	}
	return strings.Join([]string{clusterID, namespaceType, caseMode}, "-")
}

// Estimate lengths are read outside paramtable. Publish the effective value
// even if the first etcd pull emitted no event, or a later override is deleted.
func (pi *ParamItem) watchEstimateLength(set func(int)) {
	var mu sync.Mutex
	publish := func() {
		mu.Lock()
		defer mu.Unlock()
		set(getAsInt(pi.GetValue()))
	}
	pi.manager.Dispatcher.Register(pi.Key, config.NewHandler(pi.Key+".estimate", func(*config.Event) { publish() }))
	pi.manager.OnStartupSnapshot(publish)
}

// ParquetReaderBackends validates the startup reader setting and resolves it
// into concrete internal and external backends ("cpp" or "rust").
func (p *commonConfig) ParquetReaderBackends() (internal, external string, err error) {
	switch v := strings.ToLower(strings.TrimSpace(p.StorageParquetReaderBackend.GetValue())); v {
	case "cpp", "rust":
		return v, v, nil
	case "auto":
		return "cpp", "rust", nil
	default:
		return "", "", merr.WrapErrParameterInvalidMsg("%s must be one of [cpp, rust, auto], got %q",
			p.StorageParquetReaderBackend.Key, v)
	}
}

func (p *commonConfig) init(base *BaseTable) {
	// must init cluster prefix first
	p.ClusterPrefix = ParamItem{
		Key:          "msgChannel.chanNamePrefix.cluster",
		Version:      "2.1.0",
		FallbackKeys: []string{"common.chanNamePrefix.cluster"},
		DefaultValue: "by-dev",
		Doc: `Root name prefix of the channel when a message channel is created.
It is recommended to change this parameter before starting Milvus for the first time.
To share a Pulsar instance among multiple Milvus instances, consider changing this to a name rather than the default one for each Milvus instance before you start them.`,
		PanicIfEmpty: true,
		Forbidden:    true,
		Export:       true,
	}
	p.ClusterPrefix.Init(base.mgr)

	p.CloudClusterID = ParamItem{
		Key:          "common.cloud.clusterId",
		Version:      "3.0.1",
		DefaultValue: "",
		Forbidden:    true,
		Doc:          "Cloud cluster ID. Leave empty to use Talon's default namespace. Otherwise Talon uses <clusterId>-<type>-<case-mode>, with all for enabledStages=all and meta for manifest, load_open, or both.",
		Export:       true,
	}
	p.CloudClusterID.Init(base.mgr)
	p.CloudInstanceType = ParamItem{
		Key:          "common.cloud.instanceType",
		Version:      "3.0.1",
		DefaultValue: "",
		Forbidden:    true,
		Doc:          "Cloud instance type. VectorLake selects the VectorLake namespace type regardless of classType.",
		Export:       true,
	}
	p.CloudInstanceType.Init(base.mgr)
	p.CloudClassType = ParamItem{
		Key:          "common.cloud.classType",
		Version:      "3.0.1",
		DefaultValue: "",
		Forbidden:    true,
		Doc:          "Cloud class type. For non-VectorLake instances, Talon uses Tiered when classType is Tiered and others otherwise.",
		Export:       true,
	}
	p.CloudClassType.Init(base.mgr)

	pulsarPartitionKeyword := "-partition-"
	chanNamePrefix := func(prefix string) string {
		str := strings.Join([]string{p.ClusterPrefix.GetValue(), prefix}, "-")
		if strings.Contains(str, pulsarPartitionKeyword) {
			// there is a bug in pulsar client go, please refer to https://github.com/milvus-io/milvus/issues/28675
			panic("channel name can not contains '-partition-'")
		}
		return str
	}

	// --- rootcoord ---
	p.RootCoordTimeTick = ParamItem{
		Key:          "msgChannel.chanNamePrefix.rootCoordTimeTick",
		DefaultValue: "rootcoord-timetick",
		Version:      "2.1.0",
		FallbackKeys: []string{"common.chanNamePrefix.rootCoordTimeTick"},
		PanicIfEmpty: true,
		Doc: `Sub-name prefix of the message channel where the root coord publishes time tick messages.
The complete channel name prefix is ${msgChannel.chanNamePrefix.cluster}-${msgChannel.chanNamePrefix.rootCoordTimeTick}
Caution: Changing this parameter after using Milvus for a period of time will affect your access to old data.
It is recommended to change this parameter before starting Milvus for the first time.`,
		Formatter: chanNamePrefix,
		Export:    true,
	}
	p.RootCoordTimeTick.Init(base.mgr)

	p.RootCoordStatistics = ParamItem{
		Key:          "msgChannel.chanNamePrefix.rootCoordStatistics",
		DefaultValue: "rootcoord-statistics",
		Version:      "2.1.0",
		FallbackKeys: []string{"common.chanNamePrefix.rootCoordStatistics"},
		PanicIfEmpty: true,
		Doc: `Sub-name prefix of the message channel where the root coord publishes its own statistics messages.
The complete channel name prefix is ${msgChannel.chanNamePrefix.cluster}-${msgChannel.chanNamePrefix.rootCoordStatistics}
Caution: Changing this parameter after using Milvus for a period of time will affect your access to old data.
It is recommended to change this parameter before starting Milvus for the first time.`,
		Formatter: chanNamePrefix,
		Export:    true,
	}
	p.RootCoordStatistics.Init(base.mgr)

	p.RootCoordDml = ParamItem{
		Key:          "msgChannel.chanNamePrefix.rootCoordDml",
		DefaultValue: "rootcoord-dml",
		Version:      "2.1.0",
		FallbackKeys: []string{"common.chanNamePrefix.rootCoordDml"},
		PanicIfEmpty: true,
		Doc: `Sub-name prefix of the message channel where the root coord publishes Data Manipulation Language (DML) messages.
The complete channel name prefix is ${msgChannel.chanNamePrefix.cluster}-${msgChannel.chanNamePrefix.rootCoordDml}
Caution: Changing this parameter after using Milvus for a period of time will affect your access to old data.
It is recommended to change this parameter before starting Milvus for the first time.`,
		Formatter: chanNamePrefix,
		Export:    true,
	}
	p.RootCoordDml.Init(base.mgr)

	p.QueryCoordTimeTick = ParamItem{
		Key:          "msgChannel.chanNamePrefix.queryTimeTick",
		DefaultValue: "queryTimeTick",
		Version:      "2.1.0",
		FallbackKeys: []string{"common.chanNamePrefix.queryTimeTick"},
		PanicIfEmpty: true,
		Doc: `Sub-name prefix of the message channel where the query node publishes time tick messages.
The complete channel name prefix is ${msgChannel.chanNamePrefix.cluster}-${msgChannel.chanNamePrefix.queryTimeTick}
Caution: Changing this parameter after using Milvus for a period of time will affect your access to old data.
It is recommended to change this parameter before starting Milvus for the first time.`,
		Formatter: chanNamePrefix,
		Export:    true,
	}
	p.QueryCoordTimeTick.Init(base.mgr)

	p.DataCoordTimeTick = ParamItem{
		Key:          "msgChannel.chanNamePrefix.dataCoordTimeTick",
		DefaultValue: "datacoord-timetick-channel",
		Version:      "2.1.0",
		FallbackKeys: []string{"common.chanNamePrefix.dataCoordTimeTick"},
		PanicIfEmpty: true,
		Doc: `Sub-name prefix of the message channel where the data coord publishes time tick messages.
The complete channel name prefix is ${msgChannel.chanNamePrefix.cluster}-${msgChannel.chanNamePrefix.dataCoordTimeTick}
Caution: Changing this parameter after using Milvus for a period of time will affect your access to old data.
It is recommended to change this parameter before starting Milvus for the first time.`,
		Formatter: chanNamePrefix,
		Export:    true,
	}
	p.DataCoordTimeTick.Init(base.mgr)

	p.DataCoordSegmentInfo = ParamItem{
		Key:          "msgChannel.chanNamePrefix.dataCoordSegmentInfo",
		DefaultValue: "segment-info-channel",
		Version:      "2.1.0",
		FallbackKeys: []string{"common.chanNamePrefix.dataCoordSegmentInfo"},
		PanicIfEmpty: true,
		Doc: `Sub-name prefix of the message channel where the data coord publishes segment information messages.
The complete channel name prefix is ${msgChannel.chanNamePrefix.cluster}-${msgChannel.chanNamePrefix.dataCoordSegmentInfo}
Caution: Changing this parameter after using Milvus for a period of time will affect your access to old data.
It is recommended to change this parameter before starting Milvus for the first time.`,
		Formatter: chanNamePrefix,
		Export:    true,
	}
	p.DataCoordSegmentInfo.Init(base.mgr)

	p.DataCoordSubName = ParamItem{
		Key:          "msgChannel.subNamePrefix.dataCoordSubNamePrefix",
		DefaultValue: "dataCoord",
		Version:      "2.1.0",
		FallbackKeys: []string{"common.subNamePrefix.dataCoordSubNamePrefix"},
		PanicIfEmpty: true,
		Doc: `Subscription name prefix of the data coord.
Caution: Changing this parameter after using Milvus for a period of time will affect your access to old data.
It is recommended to change this parameter before starting Milvus for the first time.`,
		Formatter: chanNamePrefix,
		Export:    true,
	}
	p.DataCoordSubName.Init(base.mgr)

	p.DataCoordWatchSubPath = ParamItem{
		Key:          "msgChannel.subNamePrefix.dataCoordWatchSubPath",
		Version:      "2.1.0",
		DefaultValue: "channelwatch",
		PanicIfEmpty: true,
	}
	p.DataCoordWatchSubPath.Init(base.mgr)

	p.DataNodeSubName = ParamItem{
		Key:          "msgChannel.subNamePrefix.dataNodeSubNamePrefix",
		DefaultValue: "dataNode",
		Version:      "2.1.0",
		FallbackKeys: []string{"common.subNamePrefix.dataNodeSubNamePrefix"},
		PanicIfEmpty: true,
		Doc: `Subscription name prefix of the data node.
Caution: Changing this parameter after using Milvus for a period of time will affect your access to old data.
It is recommended to change this parameter before starting Milvus for the first time.`,
		Formatter: chanNamePrefix,
		Export:    true,
	}
	p.DataNodeSubName.Init(base.mgr)

	p.DefaultPartitionName = ParamItem{
		Key:          "common.defaultPartitionName",
		Version:      "2.0.0",
		DefaultValue: "_default",
		Forbidden:    true,
		Doc:          "Name of the default partition when a collection is created",
		Export:       true,
	}
	p.DefaultPartitionName.Init(base.mgr)

	p.DefaultIndexName = ParamItem{
		Key:          "common.defaultIndexName",
		Version:      "2.0.0",
		DefaultValue: "_default_idx",
		Doc:          "Name of the index when it is created with name unspecified",
		Export:       true,
	}
	p.DefaultIndexName.Init(base.mgr)

	p.SimdType = ParamItem{
		Key:          "common.simdType",
		Version:      "2.1.0",
		DefaultValue: "auto",
		FallbackKeys: []string{"knowhere.simdType"},
		Doc: `Default value: auto
Valid values: [auto, avx512, avx2, avx, sse4_2]
This configuration is only used by querynode and indexnode, it selects CPU instruction set for Searching and Index-building.`,
		Export: true,
	}
	p.SimdType.Init(base.mgr)

	p.IndexSliceSize = ParamItem{
		Key:          "common.indexSliceSize",
		Version:      "2.0.0",
		DefaultValue: strconv.Itoa(DefaultIndexSliceSize),
		Doc:          "Index slice size in MB",
		Export:       true,
	}
	p.IndexSliceSize.Init(base.mgr)

	p.EnableMaterializedView = ParamItem{
		Key:          "common.materializedView.enabled",
		Version:      "2.4.6",
		DefaultValue: "true", // 2.5.4 version becomes default true
	}
	p.EnableMaterializedView.Init(base.mgr)

	p.MaxDegree = ParamItem{
		Key:          "common.DiskIndex.MaxDegree",
		Version:      "2.0.0",
		DefaultValue: strconv.Itoa(DefaultMaxDegree),
		Export:       true,
	}
	p.MaxDegree.Init(base.mgr)

	p.SearchListSize = ParamItem{
		Key:          "common.DiskIndex.SearchListSize",
		Version:      "2.0.0",
		DefaultValue: strconv.Itoa(DefaultSearchListSize),
		Export:       true,
	}
	p.SearchListSize.Init(base.mgr)

	p.PQCodeBudgetGBRatio = ParamItem{
		Key:          "common.DiskIndex.PQCodeBudgetGBRatio",
		Version:      "2.0.0",
		DefaultValue: fmt.Sprintf("%f", DefaultPQCodeBudgetGBRatio),
		Export:       true,
	}
	p.PQCodeBudgetGBRatio.Init(base.mgr)

	p.BuildNumThreadsRatio = ParamItem{
		Key:          "common.DiskIndex.BuildNumThreadsRatio",
		Version:      "2.0.0",
		DefaultValue: strconv.Itoa(DefaultBuildNumThreadsRatio),
		Export:       true,
	}
	p.BuildNumThreadsRatio.Init(base.mgr)

	p.SearchCacheBudgetGBRatio = ParamItem{
		Key:          "common.DiskIndex.SearchCacheBudgetGBRatio",
		Version:      "2.0.0",
		DefaultValue: fmt.Sprintf("%f", DefaultSearchCacheBudgetGBRatio),
		Export:       true,
	}
	p.SearchCacheBudgetGBRatio.Init(base.mgr)

	p.LoadNumThreadRatio = ParamItem{
		Key:          "common.DiskIndex.LoadNumThreadRatio",
		Version:      "2.0.0",
		DefaultValue: strconv.Itoa(DefaultLoadNumThreadRatio),
		Export:       true,
	}
	p.LoadNumThreadRatio.Init(base.mgr)

	p.BeamWidthRatio = ParamItem{
		Key:          "common.DiskIndex.BeamWidthRatio",
		Version:      "2.0.0",
		DefaultValue: strconv.Itoa(DefaultBeamWidthRatio),
		Doc:          "",
		Export:       true,
	}
	p.BeamWidthRatio.Init(base.mgr)

	p.GracefulTime = ParamItem{
		Key:          "common.gracefulTime",
		Version:      "2.0.0",
		DefaultValue: strconv.Itoa(DefaultGracefulTime),
		Doc:          "milliseconds. it represents the interval (in ms) by which the request arrival time needs to be subtracted in the case of Bounded Consistency.",
		Export:       true,
	}
	p.GracefulTime.Init(base.mgr)

	p.GracefulStopTimeout = ParamItem{
		Key:          "common.gracefulStopTimeout",
		Version:      "2.2.1",
		DefaultValue: strconv.Itoa(DefaultGracefulStopTimeout),
		Doc:          "seconds. it will force quit the server if the graceful stop process is not completed during this time.",
		Export:       true,
	}
	p.GracefulStopTimeout.Init(base.mgr)

	p.ParquetStatsSkipIndex = ParamItem{
		Key:          "common.parquetStatsSkipIndex.enabled",
		Version:      "2.6.0",
		DefaultValue: "true",
		Doc: "whether to force one row group per cache cell and build the sealed-segment chunk skip index from parquet footer statistics. " +
			"When enabled, packing is 1:1 even without usable statistics; disabling allows target-size packing. " +
			"Takes effect only at startup (not refreshable): the flag decides the segment cache cell layout, which must not change while queries are running. " +
			"Storage v2 segments only; manifest-based (v3) segments do not build this index yet.",
		Export: true,
	}
	p.ParquetStatsSkipIndex.Init(base.mgr)

	p.StorageType = ParamItem{
		Key:          "common.storageType",
		Version:      "2.0.0",
		DefaultValue: "remote",
		Doc:          "please adjust in embedded Milvus: local, available values are [local, remote], value minio is deprecated, use remote instead",
		Export:       true,
	}
	p.StorageType.Init(base.mgr)

	p.ManifestTransactionRetryLimit = ParamItem{
		Key:          "common.storage.manifestTransactionRetryLimit",
		Version:      "2.6.10",
		DefaultValue: "10",
		Doc:          "Maximum number of retry attempts for V3 storage manifest transaction commits on optimistic concurrency conflicts",
		Export:       true,
	}
	p.ManifestTransactionRetryLimit.Init(base.mgr)

	p.ManifestFFIConcurrency = ParamItem{
		Key:          "common.storage.manifestFFIConcurrency",
		Version:      "3.0.0",
		DefaultValue: "128",
		Formatter: func(v string) string {
			return strconv.Itoa(min(2048, max(1, getAsInt(v))))
		},
		Doc: "Maximum number of goroutines that may concurrently execute blocking milvus-storage manifest FFI calls " +
			"in one process. cgo pins each such goroutine to an OS thread, so unbounded concurrency across the " +
			"synchronous manifest transaction/filesystem entry points and the async manifest executor workers inflates " +
			"thread count and process RSS (observed 1500+ cgo threads / multiple GBs on coordinators). The budget is " +
			"process-wide and shared by every component in the process. Values are clamped to [1, 2048]; read once at " +
			"first manifest I/O, changes require restart.",
		Export: false,
	}
	p.ManifestFFIConcurrency.Init(base.mgr)

	p.HighPriorityThreadCoreCoefficient = ParamItem{
		Key:          "common.threadCoreCoefficient.highPriority",
		Version:      "2.0.0",
		DefaultValue: strconv.Itoa(DefaultHighPriorityThreadCoreCoefficient),
		Doc: "This parameter specify how many times the number of threads " +
			"is the number of cores in high priority pool",
		Export: true,
	}
	p.HighPriorityThreadCoreCoefficient.Init(base.mgr)

	p.MiddlePriorityThreadCoreCoefficient = ParamItem{
		Key:          middlePriorityKey,
		Version:      "2.0.0",
		DefaultValue: strconv.Itoa(DefaultMiddlePriorityThreadCoreCoefficient),
		Doc:          "CPU multiplier for the native middle-priority pool, capped by maxThreadsSize.",
		Export:       true,
	}
	p.MiddlePriorityThreadCoreCoefficient.Init(base.mgr)

	p.LowPriorityThreadCoreCoefficient = ParamItem{
		Key:          "common.threadCoreCoefficient.lowPriority",
		Version:      "2.0.0",
		DefaultValue: strconv.Itoa(DefaultLowPriorityThreadCoreCoefficient),
		Doc: "This parameter specify how many times the number of threads " +
			"is the number of cores in low priority pool",
		Export: true,
	}
	p.LowPriorityThreadCoreCoefficient.Init(base.mgr)

	p.CGOFutureReadyNotifierEnabled = ParamItem{
		Key:          "common.cgoFutureReadyNotifier.enabled",
		Version:      "3.0.8",
		DefaultValue: "true",
		Doc: "Deliver cgo future completions through an eventfd watched by the Go netpoller " +
			"instead of a C-to-Go callback. The callback path can leave the woken goroutine " +
			"stranded on a P parked in syscall state until sysmon retakes it (10-20ms on a quiet node). " +
			"Set to false to fall back to the callback path.",
		Export: false,
	}
	p.CGOFutureReadyNotifierEnabled.Init(base.mgr)

	p.ThreadPoolMaxThreadsSize = ParamItem{
		Key:          "common.threadCoreCoefficient.maxThreadsSize",
		Version:      "2.6.13",
		DefaultValue: strconv.Itoa(DefaultThreadPoolMaxThreadsSize),
		Doc:          "Maximum thread count for the high, middle and low priority pools; only effective when greater than 0. Does not limit the search fanout pool.",
		Export:       true,
	}
	p.ThreadPoolMaxThreadsSize.Init(base.mgr)

	p.ArrowCPUThreadPoolCoefficient = ParamItem{
		Key:          "common.arrow.cpuThreadPoolCoefficient",
		Version:      "3.0.1",
		DefaultValue: "1",
		Doc: `Coefficient for the process-wide Arrow CPU pool and shared storage Tokio worker count. ` +
			`Threads = max(1, CPU cores x coefficient), truncated to an integer and capped by ` +
			`common.arrow.cpuThreadPoolMaxCapacity when > 0. 0 uses CPU cores and ignores the cap. ` +
			`Must be finite and nonnegative. Takes effect only at startup; requires a restart.`,
		Forbidden: true,
		Export:    false,
	}
	p.ArrowCPUThreadPoolCoefficient.Init(base.mgr)

	p.ArrowCPUThreadPoolMaxCapacity = ParamItem{
		Key:          "common.arrow.cpuThreadPoolMaxCapacity",
		Version:      "3.0.1",
		DefaultValue: "0",
		Doc: `Upper bound on the Arrow CPU pool and shared storage Tokio worker count. ` +
			`0 disables the cap. Has no effect when common.arrow.cpuThreadPoolCoefficient is 0. ` +
			`Must be a nonnegative int32. Takes effect only at startup; requires a restart.`,
		Forbidden: true,
		Export:    false,
	}
	p.ArrowCPUThreadPoolMaxCapacity.Init(base.mgr)

	p.ArrowIOThreadPoolCoefficient = ParamItem{
		Key:          "common.arrow.ioThreadPoolCoefficient",
		Version:      "3.0.0",
		DefaultValue: "-1",
		Doc: `Coefficient for the process-wide Arrow IO pool and shared storage Tokio blocking-thread limit. ` +
			`-1 uses common.arrow.dataNodeIOThreadPoolCoefficient on a dedicated DataNode and 1 elsewhere. ` +
			`Threads = max(1, CPU cores x coefficient), truncated to an integer and capped by ` +
			`common.arrow.ioThreadPoolMaxCapacity when > 0. 0 uses 8 threads and ignores the cap. ` +
			`Explicit coefficients must be finite and nonnegative. Requires restart.`,
		Forbidden: true,
		Export:    true,
	}
	p.ArrowIOThreadPoolCoefficient.Init(base.mgr)

	p.DataNodeIOThreadPoolCoefficient = ParamItem{
		Key:          "common.arrow.dataNodeIOThreadPoolCoefficient",
		Version:      "3.0.7",
		DefaultValue: "4",
		Doc:          "IO threads per CPU on a dedicated DataNode when common.arrow.ioThreadPoolCoefficient is -1. The common IO thread cap still applies. Requires restart.",
		Forbidden:    true,
		Export:       true,
	}
	p.DataNodeIOThreadPoolCoefficient.Init(base.mgr)

	p.ArrowIOThreadPoolMaxCapacity = ParamItem{
		Key:          "common.arrow.ioThreadPoolMaxCapacity",
		Version:      "3.0.0",
		DefaultValue: "0",
		Doc: `Upper bound on the Arrow IO pool and shared storage Tokio blocking-thread limit. ` +
			`0 disables the cap. Has no effect when common.arrow.ioThreadPoolCoefficient is 0. ` +
			`Must be a nonnegative int32. Takes effect only at startup; requires a restart.`,
		Forbidden: true,
		Export:    false,
	}
	p.ArrowIOThreadPoolMaxCapacity.Init(base.mgr)

	p.ReadBatchCount = ParamItem{
		Key:          "common.storage.readBatchCount",
		Version:      "3.0.0",
		DefaultValue: "4",
		Formatter: func(v string) string {
			if getAsInt64(v) <= 0 {
				return p.ReadBatchCount.DefaultValue
			}
			return v
		},
		Doc:    "Divisor of the task read basis for each round, shared across concurrent readers.",
		Export: true,
	}
	p.ReadBatchCount.Init(base.mgr)

	p.WriteBufferCoefficient = ParamItem{
		Key:          "common.storage.writeBufferCoefficient",
		Version:      "3.0.0",
		DefaultValue: "4",
		Formatter: func(v string) string {
			if getAsInt64(v) <= 0 {
				return p.WriteBufferCoefficient.DefaultValue
			}
			return v
		},
		Doc:    "Divide the task's base memory budget by this positive integer and the number of output buffers. The default of 4 assigns a quarter to writes.",
		Export: true,
	}
	p.WriteBufferCoefficient.Init(base.mgr)

	p.WriterMemorySizeInMB = ParamItem{
		Key:          "common.storage.writerMemorySizeInMB",
		Version:      "3.0.0",
		DefaultValue: "32",
		Formatter: func(v string) string {
			if n := getAsInt64(v); n <= 0 || n > (1<<63-1)>>20 {
				return p.WriterMemorySizeInMB.DefaultValue
			}
			return v
		},
		Doc:    "Estimated memory per open writer in MiB. Smaller output buffers and sorted outputs use local staging before parallel upload.",
		Export: true,
	}
	p.WriterMemorySizeInMB.Init(base.mgr)

	p.ArrowReaderHoleSizeLimitBytes = ParamItem{
		Key:          "common.arrow.reader.holeSizeLimitBytes",
		Version:      "2.6.16",
		DefaultValue: "0",
		Doc: `Maximum byte gap between adjacent Arrow read ranges that can be coalesced. ` +
			`0 keeps Arrow's default. Increasing this can reduce remote object-store GET ` +
			`count by reading small holes between Parquet column chunk ranges.`,
		Export: false,
	}
	p.ArrowReaderHoleSizeLimitBytes.Init(base.mgr)

	p.ArrowReaderRangeSizeLimitBytes = ParamItem{
		Key:          "common.arrow.reader.rangeSizeLimitBytes",
		Version:      "2.6.16",
		DefaultValue: "0",
		Doc: `Maximum size in bytes of a coalesced Arrow read range. 0 keeps Arrow's ` +
			`default. Increase this with holeSizeLimitBytes when larger remote reads ` +
			`are needed to amortize object-store request latency.`,
		Export: false,
	}
	p.ArrowReaderRangeSizeLimitBytes.Init(base.mgr)

	p.StorageReaderThreadPoolSize = ParamItem{
		Key:          "common.storage.readerThreadPoolSize",
		Version:      "3.0.0",
		DefaultValue: "-1",
		Doc: "Process-wide storage reader threads. -1 uses common.storage.dataNodeReaderThreadPoolCoefficient on a dedicated DataNode and zero elsewhere. " +
			"Positive values up to 1024 also affect co-located readers. Zero cannot destroy an existing pool without a restart.",
		Export: true,
	}
	p.StorageReaderThreadPoolSize.Init(base.mgr)

	p.DataNodeReaderThreadPoolCoefficient = ParamItem{
		Key:          "common.storage.dataNodeReaderThreadPoolCoefficient",
		Version:      "3.0.7",
		DefaultValue: "4",
		Doc:          "Reader threads per CPU on a dedicated DataNode when common.storage.readerThreadPoolSize is -1. Capped at 1024 threads. Requires restart.",
		Forbidden:    true,
		Export:       true,
	}
	p.DataNodeReaderThreadPoolCoefficient.Init(base.mgr)

	p.BuildIndexThreadPoolRatio = ParamItem{
		Key:          "common.buildIndexThreadPoolRatio",
		Version:      "2.4.0",
		DefaultValue: strconv.FormatFloat(DefaultKnowhereThreadPoolNumRatioInBuildOfStandalone, 'f', 2, 64),
		Export:       true,
	}
	p.BuildIndexThreadPoolRatio.Init(base.mgr)

	p.CredentialBrokerAllowedEndpoints = ParamItem{
		Key:          "common.security.credentialBrokerAllowedEndpoints",
		Sensitivity:  Sensitive,
		Version:      "3.0.0",
		DefaultValue: "[]",
		Export:       true,
		// Keep file/env changes effective after restart; do not persist this in etcd.
		Doc: "Configured initial Broker URLs for External Tables, including legacy Azure Brokers.\n" +
			"Redirects follow storage SDK defaults; redirect targets are not checked.\n" +
			"JSON array string, not a YAML list or comma-separated URLs.\n" +
			"Example: '[\"https://broker.example.com/token?scope=a,b\"]'\n" +
			"Credential broker requests whose endpoint is not on this allow-list are rejected.\n" +
			"Empty or [] denies all Brokers. Restart all components after changing this value.",
	}
	p.CredentialBrokerAllowedEndpoints.Init(base.mgr)
	var brokerEndpoints []string
	if raw := strings.TrimSpace(p.CredentialBrokerAllowedEndpoints.GetValue()); raw != "" {
		if err := json.Unmarshal([]byte(raw), &brokerEndpoints); err != nil || brokerEndpoints == nil {
			panic("common.security.credentialBrokerAllowedEndpoints must be a JSON array of URL strings")
		}
	}
	p.AllowExternalTableServerIdentity = ParamItem{
		Key:          "common.security.allowExternalTableServerIdentity",
		Version:      "3.0.8",
		DefaultValue: "false",
		Export:       true,
		Doc: "Whether External Tables may read with the cloud identity of the Milvus components that open their files:\n" +
			"extfs.use_iam=true, extfs.role_arn or extfs.gcp_target_service_account without a credential Broker.\n" +
			"When false, an External Table uses access keys or a Broker listed in credentialBrokerAllowedEndpoints.\n" +
			"Restart all components after changing this value. It cannot be changed through the management API.",
	}
	p.AllowExternalTableServerIdentity.Init(base.mgr)
	brokerPolicy, brokerErr := specutil.NewBrokerPolicy(brokerEndpoints)
	if brokerErr != nil {
		panic(brokerErr)
	}
	p.credentialBrokerPolicy = brokerPolicy.WithServerIdentity(p.AllowExternalTableServerIdentity.GetAsBool())

	p.AuthorizationEnabled = ParamItem{
		Key:          "common.security.authorizationEnabled",
		Version:      "2.0.0",
		DefaultValue: "false",
		Export:       true,
		Doc:          `Whether to enable authorization. When true, requests are authenticated and checked against role-based access control (RBAC) privileges.`,
	}
	p.AuthorizationEnabled.Init(base.mgr)

	p.AdminAuthEnabled = ParamItem{
		Key:          "common.security.adminAuthEnabled",
		Version:      "3.0.0",
		DefaultValue: "false",
		Doc: `Whether the metrics port (default 9091) requires root HTTP Basic authentication
for /management/*, /log/level, /eventlog, /debug/pprof/* and the web console.
Probes and scrapes remain open; the retired /api/v1/health endpoint is no longer served.
Requests without Origin or Fetch Metadata must include X-Milvus-Admin-Request: true.
Use HTTPS for the browser console and preserve Fetch Metadata at the reverse proxy.
Root hashes are cached for 10 seconds; a failed refresh may reuse the last hash for
up to 10 minutes after its last fetch, including a password rotated during an outage.
A Proxy receiving a root credential notification revokes that cached hash and any
in-flight verification results; it returns 503 if the current hash cannot be fetched.
Other nodes and Proxies that have not received the notification retain the TTL policy.
Update graceful-shutdown and profiling clients before enabling. The eventlog gRPC
stream becomes loopback-only. This port remains plaintext: use a trusted network
or TLS proxy and rotate root with UpdateCredential, not defaultRootPassword.
Not settable through /management/config/alter. Watch milvus_admin_auth_total.`,
		Export: true,
		// Deliberately NOT Immutable. ProcessImmutableConfigs persists an
		// Immutable key's value into etcd on first startup, and the etcd source
		// outranks file and env, so the first boot of any cluster would pin
		// "false" there and an operator later setting adminAuthEnabled: true in
		// yaml would get no gate and no warning. /management/config/alter
		// instead rejects this key unconditionally, including while the gate
		// is off, so an anonymous request cannot persist a disabling value.
	}
	p.AdminAuthEnabled.Init(base.mgr)

	p.FeatureUsageEnabled = ParamItem{
		Key:          "common.security.featureUsageEnabled",
		Version:      "3.0.1",
		DefaultValue: "true",
		Doc: `Whether to expose the feature usage report at GET /management/feature_usage on the Proxy
management port. The endpoint requires HTTP Basic Auth as root. See
docs/design-docs/design_docs/20260902-feature-usage-reporting.md.`,
		Export: true,
	}
	p.FeatureUsageEnabled.Init(base.mgr)

	p.FeatureUsageCountersEnabled = ParamItem{
		Key:          "common.featureUsage.countersEnabled",
		Version:      "3.0.1",
		DefaultValue: "true",
		Doc: `Whether the components count feature usage on their request paths (Proxy, QueryNode)
and at task creation (DataCoord). One branch and one atomic add per counted feature.
It is read once at component start; the report endpoint is gated separately by
common.security.featureUsageEnabled.`,
		Export: true,
	}
	p.FeatureUsageCountersEnabled.Init(base.mgr)

	p.SuperUsers = ParamItem{
		Key:     "common.security.superUsers",
		Version: "2.2.1",
		Doc: `The superusers will ignore some system check processes,
like the old password verification when updating the credential`,
		DefaultValue: "",
		Export:       true,
		// A list of user names, not a credential: knowing who the superusers are
		// does not let anyone authenticate as one, so it stays readable through
		// ShowConfigurations and /management/config/get as reviewed access
		// metadata. Sensitivity does not change the management write contract;
		// authentication and authorization are handled separately.
		//
		// The metadata records that decision for TestSensitiveParamItemsMarked; no
		// runtime fallback pattern matches this key, so it changes nothing by
		// itself.
		Sensitivity: NonSensitive,
	}
	p.SuperUsers.Init(base.mgr)

	p.DefaultRootPassword = ParamItem{
		Key:     "common.security.defaultRootPassword",
		Version: "2.4.7",
		Doc: `default password for root user. The maximum length is 72 characters. 
Large numeric passwords require double quotes to avoid yaml parsing precision issues.`,
		DefaultValue: "Milvus",
		Export:       true,
		// Sensitive but deliberately NOT Immutable: ProcessImmutableConfigs
		// persists every Immutable key's current value into etcd on first
		// startup, so marking a credential Immutable would copy it into etcd in
		// cleartext -- the opposite of what redacting it from a configuration
		// projection is for. See TestNoCredentialIsImmutable.
		Sensitivity: Sensitive,
	}
	p.DefaultRootPassword.Init(base.mgr)

	p.PasswordHashAlgorithm = ParamItem{
		Key:     "common.security.passwordHashAlgorithm",
		Version: "3.1.0",
		Doc: `Algorithm used to hash newly created or updated passwords: bcrypt or pbkdf2-sha512.
pbkdf2-sha512 is a FIPS-approved key derivation function. On a build with MILVUS_FIPS_ENABLED=ON it runs in the FIPS 140-3 Go Cryptographic Module.
Existing hashes keep working after a change and are rehashed only when the password is updated, including the root hash created at first startup.
Upgrade every node, and every cluster in a CDC topology, before selecting pbkdf2-sha512: older versions cannot verify these hashes, and they stop verifying after a downgrade.`,
		DefaultValue: "bcrypt",
		Export:       true,
		Sensitivity:  NonSensitive,
	}
	p.PasswordHashAlgorithm.Init(base.mgr)

	p.RootShouldBindRole = ParamItem{
		Key:          "common.security.rootShouldBindRole",
		Version:      "2.5.4",
		Doc:          "Whether the root user should bind a role when the authorization is enabled.",
		DefaultValue: "false",
		Export:       true,
	}
	p.RootShouldBindRole.Init(base.mgr)

	p.EnablePublicPrivilege = ParamItem{
		Key: "common.security.enablePublicPrivilege",
		Formatter: func(originValue string) string { // compatible with old version
			fallbackValue := base.Get("proxy.enablePublicPrivilege")
			if fallbackValue == "false" {
				return "false"
			}
			return originValue
		},
		Version:      "2.5.4",
		Doc:          "Whether to enable public privilege",
		DefaultValue: "true",
		Export:       true,
	}
	p.EnablePublicPrivilege.Init(base.mgr)

	p.ClusterName = ParamItem{
		Key:          "common.cluster.name",
		Version:      "2.0.0",
		DefaultValue: "",
	}
	p.ClusterName.Init(base.mgr)

	p.SessionTTL = ParamItem{
		Key:          "common.session.ttl",
		Version:      "2.0.0",
		DefaultValue: "15",
		Doc:          "ttl value when session granting a lease to register service",
		Export:       true,
	}
	p.SessionTTL.Init(base.mgr)

	p.SessionRetryTimes = ParamItem{
		Key:          "common.session.retryTimes",
		Version:      "2.0.0",
		DefaultValue: "30",
		Doc:          "retry times when session sending etcd requests",
		Export:       true,
	}
	p.SessionRetryTimes.Init(base.mgr)

	p.PreCreatedTopicEnabled = ParamItem{
		Key:          "common.preCreatedTopic.enabled",
		Version:      "2.3.0",
		DefaultValue: "false",
	}
	p.PreCreatedTopicEnabled.Init(base.mgr)

	p.TopicNames = ParamItem{
		Key:     "common.preCreatedTopic.names",
		Version: "2.3.0",
	}
	p.TopicNames.Init(base.mgr)

	p.TimeTicker = ParamItem{
		Key:     "common.preCreatedTopic.timeticker",
		Version: "2.3.0",
	}
	p.TimeTicker.Init(base.mgr)

	p.JSONMaxLength = ParamItem{
		Key:          "common.JSONMaxLength",
		Version:      "2.2.9",
		DefaultValue: fmt.Sprint(64 << 10),
	}
	p.JSONMaxLength.Init(base.mgr)

	p.VarCharLengthAvg = ParamItem{
		Key:          "common.estimate.varCharLengthAvg",
		Version:      "2.6.8",
		DefaultValue: fmt.Sprint(typeutil.GetVarCharEstimateLength()),
		Doc:          "average length considered per VarChar/Text field when estimating record size",
		Export:       true,
	}
	p.VarCharLengthAvg.Init(base.mgr)
	p.VarCharLengthAvg.watchEstimateLength(typeutil.SetVarCharEstimateLength)

	p.DynamicFieldLengthAvg = ParamItem{
		Key:          "common.estimate.dynamicFieldLengthAvg",
		Version:      "2.6.8",
		DefaultValue: fmt.Sprint(typeutil.GetDynamicFieldEstimateLength()),
		Doc:          "average length considered per JSON/Array/Geometry field when estimating record size",
		Export:       true,
	}
	p.DynamicFieldLengthAvg.Init(base.mgr)
	p.DynamicFieldLengthAvg.watchEstimateLength(typeutil.SetDynamicFieldEstimateLength)

	p.SparseFloatVectorSize = ParamItem{
		Key:          "common.estimate.sparseFloatVectorSize",
		Version:      "2.6.8",
		DefaultValue: fmt.Sprint(typeutil.GetSparseFloatVectorEstimateLength()),
		Doc:          "fallback size (bytes) used when estimating sparse float vector fields",
		Export:       true,
	}
	p.SparseFloatVectorSize.Init(base.mgr)
	p.SparseFloatVectorSize.watchEstimateLength(typeutil.SetSparseFloatVectorEstimateLength)

	p.MetricsPort = ParamItem{
		Key:          "common.MetricsPort",
		Version:      "2.3.0",
		DefaultValue: "9091",
	}
	p.MetricsPort.Init(base.mgr)

	p.CollectionLevelMetricsMode = ParamItem{
		Key:          "common.metrics.collectionLevelMode",
		Version:      "3.0.0",
		DefaultValue: metrics.CollectionLevelMetricsModeFull,
		Doc:          "controls collection/VChannel-scoped Prometheus metrics: full keeps collection and VChannel values, aggregate replaces them with all and suppresses gauges without a truthful aggregate",
		Export:       true,
	}
	p.CollectionLevelMetricsMode.Init(base.mgr)

	p.MaxWLockConditionalWaitTime = ParamItem{
		Key:          "common.locks.maxWLockConditionalWaitTime",
		Version:      "2.5.4",
		DefaultValue: "600",
		Doc:          "seconds before logging a wlock conditional wait that is taking long; the wait itself is not bounded by this value",
		Export:       true,
	}
	p.MaxWLockConditionalWaitTime.Init(base.mgr)

	p.EnableCollectionWithoutVector = ParamItem{
		Key:          "common.enableCollectionWithoutVector",
		Version:      "3.0.0",
		DefaultValue: "true",
		Doc: `Whether a collection may have no vector field: CreateCollection accepts such a schema, and the last
vector field of a collection may be dropped. Such a collection supports every operation except search;
a nullable vector field can be added to it later, which makes it a vector collection.
Turning it off rejects new requests to create such a collection, or to drop the last vector field of one,
on this cluster. Collections that already exist keep working, and collections received through
replication are not affected.
It may be turned off for the duration of a rolling upgrade: such a collection created while an old role
is still running cannot be loaded or compacted until every role is upgraded.`,
		Export: true,
	}
	p.EnableCollectionWithoutVector.Init(base.mgr)

	p.Stv2SplitSystemColumn = ParamItem{
		Key:          "common.storage.stv2.splitSystemColumn.enabled",
		Version:      "2.6.2",
		DefaultValue: "true",
		Doc:          "enable split system column policy in storage v2",
		Export:       true,
	}
	p.Stv2SplitSystemColumn.Init(base.mgr)

	p.Stv2SystemColumnIncludePK = ParamItem{
		Key:          "common.storage.stv2.splitSystemColumn.includePK",
		Version:      "2.6.2",
		DefaultValue: "true",
		Doc:          "whether split system column policy include pk field",
		Export:       true,
	}
	p.Stv2SystemColumnIncludePK.Init(base.mgr)

	p.Stv2SystemColumnIncludePartitionKey = ParamItem{
		Key:          "common.storage.stv2.splitSystemColumn.includePartitionKey",
		Version:      "2.6.2",
		DefaultValue: "true",
		Doc:          "whether split system column policy include partition key field",
		Export:       false,
	}
	p.Stv2SystemColumnIncludePartitionKey.Init(base.mgr)

	p.Stv2SystemColumnIncludeClusteringKey = ParamItem{
		Key:          "common.storage.stv2.splitSystemColumn.includeClusteringKey",
		Version:      "2.6.2",
		DefaultValue: "false",
		Doc:          "Include clustering keys in the system column group. When disabled, regular column grouping rules apply.",
		Export:       false,
	}
	p.Stv2SystemColumnIncludeClusteringKey.Init(base.mgr)

	p.Stv2SplitByAvgSize = ParamItem{
		Key:          "common.storage.stv2.splitByAvgSize.enabled",
		Version:      "2.6.2",
		DefaultValue: "true",
		Doc:          "enable split by average size policy in storage v2",
		Export:       true,
	}
	p.Stv2SplitByAvgSize.Init(base.mgr)

	p.Stv2SplitAvgSizeThreshold = ParamItem{
		Key:          "common.storage.stv2.splitByAvgSize.threshold",
		Version:      "2.6.2",
		DefaultValue: "1024",
		Doc:          "split by average size policy threshold(in bytes) in storage v2",
		Export:       true,
	}
	p.Stv2SplitAvgSizeThreshold.Init(base.mgr)

	p.StoragePathPrefix = ParamItem{
		Key:          "common.storage.pathPrefix",
		Version:      "2.3.4",
		DefaultValue: "",
	}
	p.StoragePathPrefix.Init(base.mgr)

	p.StorageZstdConcurrency = ParamItem{
		Key:          "common.storage.zstd.concurrency",
		Version:      "2.6.0",
		DefaultValue: "1",
		Doc: `The number of concurrent zstd compress threads for one binlog generation, 0 means use all cores.
Every concurrent zstd compress thread will use additional memory.
The default value is 1, which is enough for most cases.`,
		Export: false,
	}
	p.StorageZstdConcurrency.Init(base.mgr)

	p.StorageReadRetryAttempts = ParamItem{
		Key:          "common.storage.readRetryAttempts",
		Version:      "2.6.8",
		DefaultValue: "10",
		Doc:          "The number of retry attempts for reading from object storage; only retryable errors will trigger a retry.",
		Export:       false,
	}
	p.StorageReadRetryAttempts.Init(base.mgr)

	p.StorageParquetReaderBackend = ParamItem{
		Key:          "common.storage.parquetReaderBackend",
		Version:      "3.1.0",
		DefaultValue: "cpp",
		Forbidden:    true,
		Doc:          "V3 Parquet reader backend in milvus-storage format dispatch paths (excludes legacy V2 packed files such as _delta). Options: [cpp, rust, auto]. auto uses rust for external collections and cpp for internal collections. Rust supports 16/32-byte AES_GCM_V1 CMEK keys only (not 24-byte AES-192). Requires a restart.",
		Export:       true,
	}
	p.StorageParquetReaderBackend.Init(base.mgr)

	p.ExternalVectorPartialNullPolicy = ParamItem{
		Key:          "common.storage.externalVector.partialNullPolicy",
		Version:      "3.0.1",
		DefaultValue: "error",
		Doc: `Policy for parent-valid external dense-vector rows containing a mix of valid and null child elements.
Options: error, null. error rejects the row as malformed input; null promotes the whole row to a row-level null when the field is nullable.
Rows whose child elements are all null are always promoted to row-level null for nullable fields, regardless of this setting.`,
		Export: true,
	}
	p.ExternalVectorPartialNullPolicy.Init(base.mgr)

	p.ExternalSparseConversionMemoryLimit = ParamItem{
		Key:          "common.storage.externalSparseVector.conversionMemoryLimit",
		Version:      "3.0.1",
		DefaultValue: "268435456",
		Doc:          "Positive byte budget for estimated additional buffers per external sparse-vector normalization call. Includes output, Arrow offsets/validity, sorting and encoding scratch; excludes source data, allocator overhead and other concurrent calls. Ordered Binary arrays reused without conversion are exempt. Requires a restart.",
		Export:       true,
	}
	p.ExternalSparseConversionMemoryLimit.Init(base.mgr)

	p.StorageTalonMode = ParamItem{
		Key:          "common.storage.talon.mode",
		Version:      "3.0.1",
		DefaultValue: "0",
		Doc:          "Remote milvus-storage read routing within enabledStages: 0 disables Talon, 1 routes all reads through Talon, and 2 routes only small reads. Requires a restart.",
		Formatter: func(value string) string {
			parsed, err := strconv.ParseUint(value, 10, 32)
			if err != nil || parsed > 2 {
				panic(fmt.Sprintf("invalid common.storage.talon.mode: %q", value))
			}
			return strconv.FormatUint(parsed, 10)
		},
		Export: true,
	}
	p.StorageTalonMode.Init(base.mgr)

	p.StorageTalonEnabledStages = ParamItem{
		Key:          "common.storage.talon.enabledStages",
		Version:      "3.0.1",
		DefaultValue: "all",
		Forbidden:    true,
		Doc:          "Comma-separated Talon read stages: all preserves unrestricted routing; load_open enables QueryNode milvus-storage reader-open metadata, including footers; manifest enables QueryNode segment-manifest reads during load. Combine load_open,manifest to enable both. Other reads use origin storage when stages are restricted. Cannot combine all with other stages. Requires a restart.",
		Formatter: func(value string) string {
			mask, ok := common.ParseTalonEnabledStages(value)
			if !ok {
				panic(fmt.Sprintf("invalid common.storage.talon.enabledStages: %q", value))
			}
			return strconv.FormatUint(uint64(mask), 10)
		},
		Export: true,
	}
	p.StorageTalonEnabledStages.Init(base.mgr)

	p.StorageTalonEnableForExternalTable = ParamItem{
		Key:          "common.storage.talon.enableForExternalTable",
		Version:      "3.0.1",
		DefaultValue: "false",
		Doc:          "Apply the configured Talon read routing to remote External Tables when mode is 1 or 2. Requires a restart.",
		Export:       true,
	}
	p.StorageTalonEnableForExternalTable.Init(base.mgr)

	p.StorageTalonSmallReadThreshold = ParamItem{
		Key:          "common.storage.talon.smallReadThreshold",
		Version:      "3.0.1",
		DefaultValue: "524288",
		Doc:          "Inclusive request size threshold in bytes for Talon mode 2, before EOF clamping. Defaults to 512 KiB. Valid range: [1, 1048576]. Requires a restart.",
		Formatter: func(value string) string {
			parsed, err := strconv.ParseUint(value, 10, 32)
			if err != nil || parsed == 0 || parsed > 1048576 {
				panic(fmt.Sprintf("invalid common.storage.talon.smallReadThreshold: %q", value))
			}
			return strconv.FormatUint(parsed, 10)
		},
		Export: true,
	}
	p.StorageTalonSmallReadThreshold.Init(base.mgr)

	p.StorageTalonCoordinator = ParamItem{
		Key:          "common.storage.talon.coordinator",
		Version:      "3.0.1",
		DefaultValue: "",
		Doc:          "Talon coordinator address (host:port), required when Talon mode is 1 or 2. Requires a restart.",
		Export:       true,
	}
	p.StorageTalonCoordinator.Init(base.mgr)

	p.StorageTalonBlockSize = ParamItem{
		Key:          "common.storage.talon.blockSize",
		Version:      "3.0.1",
		DefaultValue: "268435456",
		Doc:          "Talon block size in bytes; must be greater than 0. Requires a restart.",
		Formatter: func(value string) string {
			parsed, err := strconv.ParseUint(value, 10, 32)
			if err != nil || parsed == 0 {
				panic(fmt.Sprintf("invalid common.storage.talon.blockSize: %q", value))
			}
			return strconv.FormatUint(parsed, 10)
		},
		Export: true,
	}
	p.StorageTalonBlockSize.Init(base.mgr)

	p.StorageTalonMaxIdlePerAddr = ParamItem{
		Key:          "common.storage.talon.maxIdlePerAddr",
		Version:      "3.0.1",
		DefaultValue: "256",
		Doc:          "Maximum idle TCP connections per peer in each Talon pool. Must be greater than 0; does not limit active connections. Requires a restart.",
		Formatter: func(value string) string {
			parsed, err := strconv.ParseUint(value, 10, 32)
			if err != nil || parsed == 0 {
				panic(fmt.Sprintf("invalid common.storage.talon.maxIdlePerAddr: %q", value))
			}
			return strconv.FormatUint(parsed, 10)
		},
		Export: true,
	}
	p.StorageTalonMaxIdlePerAddr.Init(base.mgr)

	p.StorageIopsInitialRate = ParamItem{
		Key:          "common.storage.iops.initialRate",
		Version:      "3.0.1",
		DefaultValue: strconv.FormatUint(uint64(DefaultStorageIopsInitialRate), 10),
		Doc: `Initial ObjectStore request rate used by the Lance AIMD limiter for External Table reads.
The value must be greater than 0. Values above a positive maxRate are reduced to maxRate.
The default matches the milvus-storage default.`,
		Formatter: func(value string) string {
			rate, err := strconv.ParseUint(value, 10, 32)
			if err != nil || rate == 0 {
				return strconv.FormatUint(uint64(DefaultStorageIopsInitialRate), 10)
			}
			return strconv.FormatUint(rate, 10)
		},
		Export: true,
	}
	p.StorageIopsInitialRate.Init(base.mgr)

	p.StorageIopsMaxRate = ParamItem{
		Key:          "common.storage.iops.maxRate",
		Version:      "3.0.1",
		DefaultValue: strconv.FormatUint(uint64(DefaultStorageIopsMaxRate), 10),
		Doc: `Maximum request rate allowed by the Lance AIMD limiter for External Table reads.
Set to 0 to disable the rate ceiling. This is not a strict aggregate limit across all filesystem instances.
The default matches the milvus-storage default.`,
		Formatter: func(value string) string {
			rate, err := strconv.ParseUint(value, 10, 32)
			if err != nil {
				return strconv.FormatUint(uint64(DefaultStorageIopsMaxRate), 10)
			}
			return strconv.FormatUint(rate, 10)
		},
		Export: true,
	}
	p.StorageIopsMaxRate.Init(base.mgr)

	p.TraceLogMode = ParamItem{
		Key:          "common.traceLogMode",
		Version:      "2.3.4",
		DefaultValue: "0",
		Doc:          "trace request info",
		Export:       true,
	}
	p.TraceLogMode.Init(base.mgr)

	p.BloomFilterEnabled = ParamItem{
		Key:          "common.bloomFilterEnabled",
		Version:      "3.0.0",
		DefaultValue: "true",
		Doc:          "whether to load and apply bloom filter/pk stats on querynode",
		Export:       true,
	}
	p.BloomFilterEnabled.Init(base.mgr)

	p.VisibilityFilterEnabled = ParamItem{
		Key:          "common.visibilityFilterEnabled",
		Version:      "3.0.0",
		DefaultValue: "true",
		Doc: "Deprecated: row visibility filtering (timestamp, delete, and TTL) is always enforced and can no longer be disabled. " +
			"The key is kept so existing configurations stay recognized; setting it to false fails querynode startup with an explicit error.",
		Export: false,
	}
	p.VisibilityFilterEnabled.Init(base.mgr)

	p.BloomFilterSize = ParamItem{
		Key:          "common.bloomFilterSize",
		Version:      "2.3.2",
		DefaultValue: "100000",
		Doc:          "bloom filter initial size",
		Export:       true,
	}
	p.BloomFilterSize.Init(base.mgr)

	p.BloomFilterType = ParamItem{
		Key:          "common.bloomFilterType",
		Version:      "2.4.3",
		DefaultValue: "BlockedBloomFilter",
		Doc:          "bloom filter type, support BasicBloomFilter and BlockedBloomFilter",
		Export:       true,
	}
	p.BloomFilterType.Init(base.mgr)

	p.MaxBloomFalsePositive = ParamItem{
		Key:          "common.maxBloomFalsePositive",
		Version:      "2.3.2",
		DefaultValue: "0.001",
		Doc:          "max false positive rate for bloom filter",
		Export:       true,
	}
	p.MaxBloomFalsePositive.Init(base.mgr)

	p.BloomFilterApplyBatchSize = ParamItem{
		Key:          "common.bloomFilterApplyBatchSize",
		Version:      "2.4.5",
		DefaultValue: "10000",
		Doc:          "batch size when to apply pk to bloom filter",
		Export:       true,
		Formatter: func(value string) string {
			batchSize := getAsInt(value)
			if batchSize < 1 {
				return "10000"
			}
			return strconv.Itoa(batchSize)
		},
	}
	p.BloomFilterApplyBatchSize.Init(base.mgr)

	p.PanicWhenPluginFail = ParamItem{
		Key:          "common.panicWhenPluginFail",
		Version:      "2.4.2",
		DefaultValue: "true",
		Doc:          "panic or not when plugin fail to init",
	}
	p.PanicWhenPluginFail.Init(base.mgr)

	p.UsePartitionKeyAsClusteringKey = ParamItem{
		Key:          "common.usePartitionKeyAsClusteringKey",
		Version:      "2.4.6",
		Doc:          "if true, do clustering compaction and segment prune on partition key field",
		DefaultValue: "false",
		Export:       true,
	}
	p.UsePartitionKeyAsClusteringKey.Init(base.mgr)

	p.UseVectorAsClusteringKey = ParamItem{
		Key:          "common.useVectorAsClusteringKey",
		Version:      "2.4.6",
		Doc:          "if true, do clustering compaction and segment prune on vector field",
		DefaultValue: "false",
		Export:       true,
	}
	p.UseVectorAsClusteringKey.Init(base.mgr)

	p.EnableVectorClusteringKey = ParamItem{
		Key:          "common.enableVectorClusteringKey",
		Version:      "2.4.6",
		Doc:          "if true, enable vector clustering key and vector clustering compaction",
		DefaultValue: "false",
		Export:       true,
	}
	p.EnableVectorClusteringKey.Init(base.mgr)

	p.GCEnabled = ParamItem{
		Key:          "common.gcenabled",
		FallbackKeys: []string{"queryNode.gcenabled"},
		Version:      "2.4.7",
		DefaultValue: "true",
	}
	p.GCEnabled.Init(base.mgr)

	p.GCHelperEnabled = ParamItem{
		Key:          "common.gchelper.enabled",
		FallbackKeys: []string{"queryNode.gchelper.enabled"},
		Version:      "2.4.7",
		DefaultValue: "true",
	}
	p.GCHelperEnabled.Init(base.mgr)

	p.OverloadedMemoryThresholdPercentage = ParamItem{
		Key:          "common.overloadedMemoryThresholdPercentage",
		Version:      "2.4.7",
		DefaultValue: "90",
		PanicIfEmpty: true,
		Formatter: func(v string) string {
			return fmt.Sprintf("%f", getAsFloat(v)/100)
		},
	}
	p.OverloadedMemoryThresholdPercentage.Init(base.mgr)

	p.MaximumGOGCConfig = ParamItem{
		Key:          "common.gchelper.maximumGoGC",
		FallbackKeys: []string{"queryNode.gchelper.maximumGoGC"},
		Version:      "2.4.7",
		DefaultValue: "200",
	}
	p.MaximumGOGCConfig.Init(base.mgr)

	p.MinimumGOGCConfig = ParamItem{
		Key:          "common.gchelper.minimumGoGC",
		FallbackKeys: []string{"queryNode.gchelper.minimumGoGC"},
		Version:      "2.4.7",
		DefaultValue: "30",
	}
	p.MinimumGOGCConfig.Init(base.mgr)

	p.ReadOnlyPrivileges = ParamItem{
		Key:     "common.security.readonly.privileges",
		Version: "2.4.7",
		Doc:     `use to override the default value of read-only privileges,  example: "PrivilegeQuery,PrivilegeSearch"`,
	}
	p.ReadOnlyPrivileges.Init(base.mgr)

	p.ReadWritePrivileges = ParamItem{
		Key:     "common.security.readwrite.privileges",
		Version: "2.4.7",
		Doc:     `use to override the default value of read-write privileges,  example: "PrivilegeCreateCollection,PrivilegeDropCollection"`,
	}
	p.ReadWritePrivileges.Init(base.mgr)

	p.AdminPrivileges = ParamItem{
		Key:     "common.security.admin.privileges",
		Version: "2.4.7",
		Doc:     `use to override the default value of admin privileges,  example: "PrivilegeCreateOwnership,PrivilegeDropOwnership"`,
	}
	p.AdminPrivileges.Init(base.mgr)

	p.LocalRPCEnabled = ParamItem{
		Key:          "common.localRPCEnabled",
		Version:      "2.4.18",
		DefaultValue: "false",
		Doc:          `enable local rpc for internal communication when mix or standalone mode.`,
		Export:       true,
	}
	p.LocalRPCEnabled.Init(base.mgr)

	p.InterfaceZeroCopyEnabled = ParamItem{
		Key:          "common.interface.zeroCopy",
		Version:      "2.6.14",
		DefaultValue: "false",
	}
	p.InterfaceZeroCopyEnabled.Init(base.mgr)

	p.PreferIPv6LocalIP = ParamItem{
		Key:          "common.preferIPv6",
		Version:      "2.5.10",
		DefaultValue: "false",
		Doc: `Prefer IPv6 addresses when automatically selecting the local IP.
If enabled, IPv6 ULA/global addresses will be prioritized ahead of IPv4.`,
		Export: true,
	}
	p.PreferIPv6LocalIP.Init(base.mgr)
	base.mgr.OnStartupSnapshot(func() { funcutil.PreferIPv6LocalIP.Store(p.PreferIPv6LocalIP.GetAsBool()) })

	p.SyncTaskPoolReleaseTimeoutSeconds = ParamItem{
		Key:          "common.sync.taskPoolReleaseTimeoutSeconds",
		DefaultValue: "60",
		Version:      "2.4.19",
		Doc:          "The maximum time to wait for the task to finish and release resources in the pool",
		Export:       true,
	}
	p.SyncTaskPoolReleaseTimeoutSeconds.Init(base.mgr)

	p.NodeSchedulerMaxConcurrencyRatio = ParamItem{
		Key:          "common.nodeScheduler.maxConcurrencyRatio",
		Version:      "3.0",
		DefaultValue: "2",
		Doc:          "Maximum number of tasks executed concurrently by the process-level node scheduler, expressed as a ratio of CPU cores. Must be greater than zero; 2 by default.",
		Export:       true,
	}
	p.NodeSchedulerMaxConcurrencyRatio.Init(base.mgr)

	p.EnableFastPB = ParamItem{
		Key:          "common.enableFastPB",
		Version:      "3.0",
		DefaultValue: "true",
		Doc:          "Enable fast protobuf decoding for RPC requests, query results, and search results. Disable to use the standard protobuf decoder.",
		Export:       true,
	}
	p.EnableFastPB.Init(base.mgr)
	// Only mirror the process-global ParamItem used by RPC decoding.
	// Standalone ComponentParam instances in tests must not change that state.
	if p == &params.CommonCfg {
		// The dispatcher matches normalized aliases, including etcd's key without
		// separators. Refresh from the effective config rather than event.Value.
		base.mgr.Dispatcher.Register(p.EnableFastPB.Key, config.NewHandler("common.enableFastPB.atomic", func(event *config.Event) {
			switch event.EventType {
			case config.CreateType, config.UpdateType, config.DeleteType:
				updateFastPBEnabled()
			}
		}))
		base.mgr.OnStartupSnapshot(updateFastPBEnabled)
	}

	p.EnabledOptimizeExpr = ParamItem{
		Key:          "common.enabledOptimizeExpr",
		Version:      "2.5.6",
		DefaultValue: "true",
		Doc:          "Indicates whether to enable optimize expr",
		Export:       true,
	}
	p.EnabledOptimizeExpr.Init(base.mgr)

	p.EnableDriverPrefetch = ParamItem{
		Key:          "common.enableDriverPrefetch",
		Version:      "3.0",
		DefaultValue: "false",
		Doc:          "Indicates whether to enable query driver prefetch in segcore.",
		Export:       true,
	}
	p.EnableDriverPrefetch.Init(base.mgr)

	p.UsingJSONStatsForQuery = ParamItem{
		Key:          "common.usingJSONShreddingForQuery",
		Version:      "2.6.5",
		DefaultValue: "true",
		Doc:          "Indicates whether to use json stats when query",
		FallbackKeys: []string{"common.UsingJSONStatsForQuery"},
		Export:       true,
	}
	p.UsingJSONStatsForQuery.Init(base.mgr)

	p.EnabledJSONKeyStats = ParamItem{
		Key:          "common.enabledJSONShredding",
		Version:      "2.6.5",
		DefaultValue: "true",
		Doc:          "Indicates sealedsegment whether to enable JSON key stats",
		FallbackKeys: []string{"common.enabledJSONKeyStats"},
		Export:       true,
	}
	p.EnabledJSONKeyStats.Init(base.mgr)

	p.EnabledGrowingSegmentJSONKeyStats = ParamItem{
		Key:          "common.enabledGrowingSegmentJSONShredding",
		Version:      "2.6.5",
		DefaultValue: "false",
		Doc:          "Indicates growingsegment whether to enable JSON key stats",
		FallbackKeys: []string{"common.enabledGrowingSegmentJSONKeyStats"},
		Export:       true,
	}
	p.EnabledGrowingSegmentJSONKeyStats.Init(base.mgr)

	p.EnableConfigParamTypeCheck = ParamItem{
		Key:          "common.enableConfigParamTypeCheck",
		Version:      "2.5.5",
		DefaultValue: "true",
		Doc:          "Indicates whether to enable config param type check",
		Export:       true,
	}
	p.EnableConfigParamTypeCheck.Init(base.mgr)

	p.EnablePosixMode = ParamItem{
		Key:          "common.enablePosixMode",
		Version:      "2.6.0",
		DefaultValue: "false",
		Doc:          "Specifies whether to run in POSIX mode for enhanced file system compatibility",
		Export:       true,
	}
	p.EnablePosixMode.Init(base.mgr)

	p.ClusterID = ParamItem{
		Key:          "common.clusterID",
		Version:      "2.6.3",
		DefaultValue: "0",
		Doc:          "cluster id",
		Export:       true,
		PanicIfEmpty: true,
		Formatter: func(v string) string {
			if getAsInt(v) < 0 {
				return ""
			}
			maxClusterID := (int64(1) << MaxClusterIDBits) - 1
			if getAsInt64(v) > maxClusterID {
				return ""
			}
			return v
		},
	}
	p.ClusterID.Init(base.mgr)

	p.HybridSearchRequeryPolicy = ParamItem{
		Key:          "common.requery.hybridSearchPolicy",
		Version:      "2.6.3",
		DefaultValue: "OutputVector",
		Doc:          `the policy to decide when to do requery in hybrid search, support "always", "outputvector" and "outputfields"`,
		Export:       false,
	}
	p.HybridSearchRequeryPolicy.Init(base.mgr)

	p.SearchRequeryPolicy = ParamItem{
		Key:          "common.requery.searchPolicy",
		Version:      "2.6.15",
		DefaultValue: "OutputVector",
		Doc:          `the policy to decide when to do requery in search, support "always", "outputvector" and "outputfields"`,
		Export:       false,
	}
	p.SearchRequeryPolicy.Init(base.mgr)

	p.QNFileResourceMode = ParamItem{
		Key:          "common.fileResource.mode.queryNode",
		Version:      "2.6.8",
		DefaultValue: "sync",
		Doc:          "File resource mode for query node, options: [sync, close]. Default is sync.",
		Export:       true,
	}
	p.QNFileResourceMode.Init(base.mgr)

	p.DNFileResourceMode = ParamItem{
		Key:          "common.fileResource.mode.dataNode",
		Version:      "2.6.8",
		DefaultValue: "sync",
		Doc:          "File resource mode for data node, options: [sync, ref, close]. Default is sync.",
		Export:       true,
	}
	p.DNFileResourceMode.Init(base.mgr)

	p.ProxyFileResourceMode = ParamItem{
		Key:          "common.fileResource.mode.proxy",
		Version:      "3.0",
		DefaultValue: "close",
		Doc:          "File resource mode for proxy, options: [sync, close]. Default is close.",
		Export:       true,
	}
	p.ProxyFileResourceMode.Init(base.mgr)

	p.FileResourceAllowedPath = ParamItem{
		Key:          "common.fileResource.allowedPath",
		Version:      "3.0",
		DefaultValue: "",
		Doc:          "New file resources must use this complete object-key prefix (remote storage) or absolute directory (local storage). Existing registrations are not rechecked. Empty uses the object-storage root plus /file_resource for remote storage, or localStorage.path/file_resource for local storage. Local request paths may be relative to this directory. Restart required.",
		Export:       true,
		Forbidden:    true,
	}
	p.FileResourceAllowedPath.Init(base.mgr)

	p.FileResourceMaxFileSize = ParamItem{
		Key:          "common.fileResource.maxFileSize",
		Version:      "3.0",
		DefaultValue: "256m",
		Doc:          "Maximum bytes accepted per new file resource, checked against both the reported size and actual reads. Set to 0 for unlimited size.",
		Export:       true,
		Formatter: func(v string) string {
			value := strings.ToLower(v)
			multiplier := int64(1)
			switch {
			case strings.HasSuffix(value, "gb"):
				value = strings.TrimSuffix(value, "gb")
				multiplier = 1024 * 1024 * 1024
			case strings.HasSuffix(value, "g"):
				value = strings.TrimSuffix(value, "g")
				multiplier = 1024 * 1024 * 1024
			case strings.HasSuffix(value, "mb"):
				value = strings.TrimSuffix(value, "mb")
				multiplier = 1024 * 1024
			case strings.HasSuffix(value, "m"):
				value = strings.TrimSuffix(value, "m")
				multiplier = 1024 * 1024
			case strings.HasSuffix(value, "kb"):
				value = strings.TrimSuffix(value, "kb")
				multiplier = 1024
			case strings.HasSuffix(value, "k"):
				value = strings.TrimSuffix(value, "k")
				multiplier = 1024
			}
			size, err := strconv.ParseInt(value, 10, 64)
			if err != nil || size < 0 || size > math.MaxInt64/multiplier {
				return p.FileResourceMaxFileSize.DefaultValue
			}
			return v
		},
	}
	p.FileResourceMaxFileSize.Init(base.mgr)

	p.FileResourceDownloadTimeout = ParamItem{
		Key:          "common.fileResource.downloadTimeout",
		Version:      "3.0",
		DefaultValue: "5m",
		Doc:          "Timeout for reading a single file resource during registration or download. It accepts duration strings such as 30s or 5m.",
		Export:       true,
		Formatter: func(v string) string {
			duration, err := time.ParseDuration(v)
			if err != nil || duration <= 0 {
				return "5m"
			}
			return v
		},
	}
	p.FileResourceDownloadTimeout.Init(base.mgr)

	p.FileResourceCacheTTL = ParamItem{
		Key:          "common.fileResource.cacheTtl",
		Version:      "3.0",
		DefaultValue: "15m",
		Doc:          "Idle lease for on-demand analyzer resource files after their last consumer releases them. Accepts duration strings such as 30s or 15m; 0s disables retention. Takes effect on restart.",
		Export:       true,
		Formatter: func(v string) string {
			duration, err := time.ParseDuration(v)
			if err != nil || duration < 0 {
				return "15m"
			}
			return v
		},
	}
	p.FileResourceCacheTTL.Init(base.mgr)

	p.GroupByMaxGroups = ParamItem{
		Key:          "common.groupBy.maxGroups",
		Version:      "2.6.0",
		DefaultValue: "100000",
		Doc:          "Maximum number of groups allowed in GROUP BY aggregation, enforced both per segment and during cross-segment merge. Exceeding this limit fails the query.",
		Export:       true,
		Formatter: func(v string) string {
			if getAsInt64(v) <= 0 {
				return "100000"
			}
			return v
		},
	}
	p.GroupByMaxGroups.Init(base.mgr)
	p.PercentileBuckets = ParamItem{Key: "common.percentile.defaultBuckets", Version: "3.1.0", DefaultValue: "1024", Doc: "Equal-depth summary buckets per segment, group and input field.", Export: true}
	p.PercentileBuckets.Init(base.mgr)
	p.PercentileMaxCells = ParamItem{
		Key:          "common.percentile.maxCells",
		Version:      "3.1.0",
		DefaultValue: "1000000",
		Doc:          "Maximum percentile values finalized per query. Each distinct percentile used for sorting counts once per group. Other distinct percentiles count once per returned row. Invalid or non-positive values use the default.",
		Export:       true,
		Formatter: func(v string) string {
			if getAsInt64(v) <= 0 {
				return p.PercentileMaxCells.DefaultValue
			}
			return v
		},
	}
	p.PercentileMaxCells.Init(base.mgr)
}

type gpuConfig struct {
	InitSize                            ParamItem `refreshable:"false"`
	MaxSize                             ParamItem `refreshable:"false"`
	OverloadedMemoryThresholdPercentage ParamItem `refreshable:"false"`
}

func (t *gpuConfig) init(base *BaseTable) {
	t.InitSize = ParamItem{
		Key:          "gpu.initMemSize",
		Version:      "2.3.4",
		Doc:          `Gpu Memory Pool init size`,
		Export:       true,
		DefaultValue: "2048",
	}
	t.InitSize.Init(base.mgr)

	t.MaxSize = ParamItem{
		Key:          "gpu.maxMemSize",
		Version:      "2.3.4",
		Doc:          `Gpu Memory Pool Max size`,
		Export:       true,
		DefaultValue: "4096",
	}
	t.MaxSize.Init(base.mgr)
	t.OverloadedMemoryThresholdPercentage = ParamItem{
		Key:          "gpu.overloadedMemoryThresholdPercentage",
		Version:      "2.5.4",
		Export:       true,
		DefaultValue: "95",
		Formatter: func(v string) string {
			return fmt.Sprintf("%f", getAsFloat(v)/100)
		},
	}
	t.OverloadedMemoryThresholdPercentage.Init(base.mgr)
}

type traceConfig struct {
	Exporter           ParamItem `refreshable:"false"`
	SampleFraction     ParamItem `refreshable:"false"`
	JaegerURL          ParamItem `refreshable:"false"`
	OtlpEndpoint       ParamItem `refreshable:"false"`
	OtlpMethod         ParamItem `refreshable:"false"`
	OtlpSecure         ParamItem `refreshable:"false"`
	OtlpHeaders        ParamItem `refreshable:"false"`
	InitTimeoutSeconds ParamItem `refreshable:"false"`
}

func (t *traceConfig) init(base *BaseTable) {
	t.Exporter = ParamItem{
		Key:     "trace.exporter",
		Version: "2.3.0",
		Doc: `trace exporter type, default is stdout,
optional values: ['noop','stdout', 'jaeger', 'otlp']`,
		DefaultValue: "noop",
		Export:       true,
	}
	t.Exporter.Init(base.mgr)

	t.SampleFraction = ParamItem{
		Key:          "trace.sampleFraction",
		Version:      "2.3.0",
		DefaultValue: "0",
		Doc: `fraction of traceID based sampler,
optional values: [0, 1]
Fractions >= 1 will always sample. Fractions < 0 are treated as zero.`,
		Export: true,
	}
	t.SampleFraction.Init(base.mgr)

	t.JaegerURL = ParamItem{
		Key:         "trace.jaeger.url",
		Version:     "2.3.0",
		Doc:         "when exporter is jaeger should set the jaeger's URL",
		Export:      true,
		Sensitivity: Sensitive,
	}
	t.JaegerURL.Init(base.mgr)

	t.OtlpEndpoint = ParamItem{
		Key:         "trace.otlp.endpoint",
		Version:     "2.3.0",
		Doc:         `example: "127.0.0.1:4317" for grpc, "127.0.0.1:4318" for http`,
		Export:      true,
		Sensitivity: Sensitive,
	}
	t.OtlpEndpoint.Init(base.mgr)

	t.OtlpMethod = ParamItem{
		Key:          "trace.otlp.method",
		Version:      "2.4.7",
		DefaultValue: "",
		Doc:          `otlp export method, acceptable values: ["grpc", "http"],  using "grpc" by default`,
		Export:       true,
	}
	t.OtlpMethod.Init(base.mgr)

	t.OtlpSecure = ParamItem{
		Key:          "trace.otlp.secure",
		Version:      "2.4.0",
		DefaultValue: "true",
		Export:       true,
		Sensitivity:  Sensitive,
	}
	t.OtlpSecure.Init(base.mgr)

	t.OtlpHeaders = ParamItem{
		Key:          "trace.otlp.headers",
		Version:      "2.6.0",
		DefaultValue: "",
		Doc:          "otlp header that encoded in base64",
		Export:       true,
		Sensitivity:  Sensitive,
	}
	t.OtlpHeaders.Init(base.mgr)

	t.InitTimeoutSeconds = ParamItem{
		Key:          "trace.initTimeoutSeconds",
		Version:      "2.4.4",
		DefaultValue: "10",
		Export:       true,
		Doc:          "segcore initialization timeout in seconds, preventing otlp grpc hangs forever",
	}
	t.InitTimeoutSeconds.Init(base.mgr)
}

type holmesConfig struct {
	Enable          ParamItem `refreshable:"false"`
	DumpPath        ParamItem `refreshable:"false"`
	UseCGroup       ParamItem `refreshable:"false"`
	CollectInterval ParamItem `refreshable:"false"`

	EnableDumpProfile ParamItem `refreshable:"false"`
	ProfileMinCPU     ParamItem `refreshable:"false"`
	ProfileDiffCPU    ParamItem `refreshable:"false"`
	ProfileAbsCPU     ParamItem `refreshable:"false"`
	ProfileCooldown   ParamItem `refreshable:"false"`
}

func (t *holmesConfig) init(base *BaseTable) {
	t.Enable = ParamItem{
		Key:          "holmes.enable",
		Version:      "2.5.6",
		DefaultValue: "false",
		Doc:          "enable holmes or not",
		Export:       true,
	}
	t.Enable.Init(base.mgr)

	t.DumpPath = ParamItem{
		Key:          "holmes.dumpPath",
		Version:      "2.5.6",
		DefaultValue: "/tmp",
		Doc:          "holmes dump path",
		Export:       true,
	}
	t.DumpPath.Init(base.mgr)

	t.UseCGroup = ParamItem{
		Key:          "holmes.useCGroup",
		Version:      "2.5.6",
		DefaultValue: "true",
		Doc:          "use cgroup or not",
		Export:       true,
	}
	t.UseCGroup.Init(base.mgr)

	t.CollectInterval = ParamItem{
		Key:          "holmes.collectInterval",
		Version:      "2.5.6",
		DefaultValue: "10",
		Doc:          "holmes collect interval in seconds",
		Export:       true,
	}
	t.CollectInterval.Init(base.mgr)

	t.EnableDumpProfile = ParamItem{
		Key:          "holmes.profile.enable",
		Version:      "2.5.6",
		DefaultValue: "false",
		Doc:          "enable dump profile or not",
		Export:       true,
	}
	t.EnableDumpProfile.Init(base.mgr)

	t.ProfileMinCPU = ParamItem{
		Key:          "holmes.profile.minCPU",
		Version:      "2.5.6",
		DefaultValue: "50",
		Doc:          "profile min cpu",
		Export:       true,
	}
	t.ProfileMinCPU.Init(base.mgr)

	t.ProfileDiffCPU = ParamItem{
		Key:          "holmes.profile.diffCPU",
		Version:      "2.5.6",
		DefaultValue: "50",
		Doc:          "profile diff cpu",
		Export:       true,
	}
	t.ProfileDiffCPU.Init(base.mgr)

	t.ProfileAbsCPU = ParamItem{
		Key:          "holmes.profile.absCPU",
		Version:      "2.5.6",
		DefaultValue: "90",
		Doc:          "profile abs cpu",
		Export:       true,
	}
	t.ProfileAbsCPU.Init(base.mgr)

	t.ProfileCooldown = ParamItem{
		Key:          "holmes.profile.cooldown",
		Version:      "2.5.6",
		DefaultValue: "60",
		Doc:          "profile cooldown",
		Export:       true,
	}
	t.ProfileCooldown.Init(base.mgr)
}

type logConfig struct {
	Level                       ParamItem `refreshable:"false"`
	RootPath                    ParamItem `refreshable:"false"`
	MaxSize                     ParamItem `refreshable:"false"`
	MaxAge                      ParamItem `refreshable:"false"`
	MaxBackups                  ParamItem `refreshable:"false"`
	Format                      ParamItem `refreshable:"false"`
	Stdout                      ParamItem `refreshable:"false"`
	GrpcLogLevel                ParamItem `refreshable:"false"`
	AsyncWriteEnable            ParamItem `refreshable:"false"`
	AsyncWriteFlushInterval     ParamItem `refreshable:"false"`
	AsyncWriteDroppedTimeout    ParamItem `refreshable:"false"`
	AsyncWriteNonDroppableLevel ParamItem `refreshable:"false"`
	AsyncWriteStopTimeout       ParamItem `refreshable:"false"`
	AsyncWritePendingLength     ParamItem `refreshable:"false"`
	AsyncWriteBufferSize        ParamItem `refreshable:"false"`
	AsyncWriteMaxBytesPerLog    ParamItem `refreshable:"false"`
}

func (l *logConfig) init(base *BaseTable) {
	l.Level = ParamItem{
		Key:          "log.level",
		DefaultValue: "info",
		Version:      "2.0.0",
		Doc: `Milvus log level. Option: trace, debug, info, warn, error, panic, and fatal.
It is recommended to use debug level under test and development environments, and info level in production environment.`,
		Export: true,
	}
	l.Level.Init(base.mgr)

	l.RootPath = ParamItem{
		Key:     "log.file.rootPath",
		Version: "2.0.0",
		Doc: `Root path to the log files.
The default value is set empty, indicating to output log files to standard output (stdout) and standard error (stderr).
If this parameter is set to a valid local path, Milvus writes and stores log files in this path.
Set this parameter as the path that you have permission to write.`,
		Export:      true,
		Sensitivity: NonSensitive,
	}
	l.RootPath.Init(base.mgr)

	l.MaxSize = ParamItem{
		Key:          "log.file.maxSize",
		DefaultValue: "300",
		Version:      "2.0.0",
		Doc:          "The maximum size of a log file, unit: MB.",
		Export:       true,
	}
	l.MaxSize.Init(base.mgr)

	l.MaxAge = ParamItem{
		Key:          "log.file.maxAge",
		DefaultValue: "10",
		Version:      "2.0.0",
		Doc:          "The maximum retention time before a log file is automatically cleared, unit: day. The minimum value is 1.",
		Export:       true,
	}
	l.MaxAge.Init(base.mgr)

	l.MaxBackups = ParamItem{
		Key:          "log.file.maxBackups",
		DefaultValue: "20",
		Version:      "2.0.0",
		Doc:          "The maximum number of log files to back up, unit: day. The minimum value is 1.",
		Export:       true,
	}
	l.MaxBackups.Init(base.mgr)

	l.Format = ParamItem{
		Key:          "log.format",
		DefaultValue: "text",
		Version:      "2.0.0",
		Doc:          "Milvus log format. Option: text and JSON",
		Export:       true,
	}
	l.Format.Init(base.mgr)

	l.Stdout = ParamItem{
		Key:          "log.stdout",
		DefaultValue: "true",
		Version:      "2.3.0",
		Doc:          "Stdout enable or not",
		Export:       true,
	}
	l.Stdout.Init(base.mgr)

	l.GrpcLogLevel = ParamItem{
		Key:          "grpc.log.level",
		DefaultValue: "WARNING",
		Version:      "2.0.0",
		Export:       true,
	}
	l.GrpcLogLevel.Init(base.mgr)

	l.AsyncWriteEnable = ParamItem{
		Key:          "log.asyncWrite.enable",
		DefaultValue: "true",
		Version:      "2.6.7",
		Doc:          "Enable async write for the logger.",
		Export:       false,
	}
	l.AsyncWriteEnable.Init(base.mgr)

	l.AsyncWriteFlushInterval = ParamItem{
		Key:          "log.asyncWrite.flushInterval",
		DefaultValue: "10s",
		Version:      "2.6.7",
		Doc: `The interval to flush the logs.
Lower the interval, More frequent the flush will be applied, 
Faster the logging writes can be seen by the underlying file system.`,
		Export: false,
	}
	l.AsyncWriteFlushInterval.Init(base.mgr)

	l.AsyncWriteDroppedTimeout = ParamItem{
		Key:          "log.asyncWrite.droppedTimeout",
		DefaultValue: "100ms",
		Version:      "2.6.7",
		Doc: `The maximum time a log below nonDroppableLevel waits for queue space.
If the underlying buffered writer is blocked or too slow and the pending queue
remains full when this timeout expires, the incoming log is dropped.`,
		Export: false,
	}
	l.AsyncWriteDroppedTimeout.Init(base.mgr)

	l.AsyncWriteNonDroppableLevel = ParamItem{
		Key:          "log.asyncWrite.nonDroppableLevel",
		DefaultValue: "error",
		Version:      "2.6.7",
		Doc: `The level at which a log uses a best-effort extended wait for queue space.
At or above this level, a log waits at most max(droppedTimeout, stopTimeout).
The name is retained for compatibility; it does not guarantee delivery, and these
logs are dropped if the queue remains full when that timeout expires.`,
		Export: false,
	}
	l.AsyncWriteNonDroppableLevel.Init(base.mgr)

	l.AsyncWriteStopTimeout = ParamItem{
		Key:          "log.asyncWrite.stopTimeout",
		DefaultValue: "1s",
		Version:      "2.6.7",
		Doc: `The maximum time to wait for async logging to stop. It also contributes to
the maximum enqueue wait for logs at or above nonDroppableLevel: their limit is
max(droppedTimeout, stopTimeout).
When Milvus shuts down, the async logger tries to flush pending writes to the
underlying file system until this timeout expires.`,
		Export: false,
	}
	l.AsyncWriteStopTimeout.Init(base.mgr)

	l.AsyncWritePendingLength = ParamItem{
		Key:          "log.asyncWrite.pendingLength",
		DefaultValue: "1024",
		Version:      "2.6.7",
		Doc: `The maximum number of pending write operation.
Once the underlying buffered writer is blocked or too slow, 
the pending write operation will be cached in the buffer.
The larger the pending length, the more memory is used, the less logging writes will be dropped.`,
		Export: false,
	}
	l.AsyncWritePendingLength.Init(base.mgr)

	l.AsyncWriteBufferSize = ParamItem{
		Key:          "log.asyncWrite.bufferSize",
		DefaultValue: "4k",
		Version:      "2.6.7",
		Doc: `The buffer size of the underlying bufio writer. 
The larger the buffer size, the more memory is used, 
but the less the number of writes to the underlying file system.
Because the cpp will print the log message into stdout, 
when the logging is woring with pipe like tty/docker log driver/k8s,
PIPE_BUF=4096 may interleave the go log and cpp log together, so 4kb is set as default value to avoid this.`,
		Export: false,
	}
	l.AsyncWriteBufferSize.Init(base.mgr)

	l.AsyncWriteMaxBytesPerLog = ParamItem{
		Key:          "log.asyncWrite.maxBytesPerLog",
		DefaultValue: "1m",
		Version:      "2.6.7",
		Doc: `The max bytes per log.
Once the log message exceeds the max bytes per log, it will be truncated.`,
		Export: false,
	}
	l.AsyncWriteMaxBytesPerLog.Init(base.mgr)
}

// /////////////////////////////////////////////////////////////////////////////
// --- mixcoord ---
type mixCoordConfig struct {
	EnableActiveStandby ParamItem `refreshable:"false"`
}

func (p *mixCoordConfig) init(base *BaseTable) {
	p.EnableActiveStandby = ParamItem{
		Key:          "mixCoord.enableActiveStandby",
		Version:      "2.6.0",
		DefaultValue: "false",
		Export:       true,
		FallbackKeys: []string{"rootCoord.enableActiveStandby"},
		Doc: `Whether to enable active-standby mode for mixCoord. When enabled, a standby mixCoord
keeps its progress synchronized with the active one and takes over if the active instance fails.
If this key is not set, the value of rootCoord.enableActiveStandby applies.`,
	}
	p.EnableActiveStandby.Init(base.mgr)
}

// /////////////////////////////////////////////////////////////////////////////
// --- rootcoord ---
type rootCoordConfig struct {
	DmlChannelNum               ParamItem `refreshable:"false"`
	MaxPartitionNum             ParamItem `refreshable:"true"`
	MinSegmentSizeToEnableIndex ParamItem `refreshable:"true"`
	EnableActiveStandby         ParamItem `refreshable:"false"`
	MaxDatabaseNum              ParamItem `refreshable:"true"`
	MaxGeneralCapacity          ParamItem `refreshable:"true"`
	GracefulStopTimeout         ParamItem `refreshable:"true"`
	UseLockScheduler            ParamItem `refreshable:"true"`
	DefaultDBProperties         ParamItem `refreshable:"false"`

	// Client telemetry. RootCoord reads these once, when it builds the telemetry manager,
	// so they are not refreshable: a running manager keeps the values it started with.
	ClientTelemetryCleanupInterval            ParamItem `refreshable:"false"`
	ClientTelemetryInactiveClientThreshold    ParamItem `refreshable:"false"`
	ClientTelemetryClientStatusThreshold      ParamItem `refreshable:"false"`
	ClientTelemetryCommandCleanupTimeout      ParamItem `refreshable:"false"`
	ClientTelemetryMaxMetricsPerClient        ParamItem `refreshable:"false"`
	ClientTelemetryMaxOperationTypesPerClient ParamItem `refreshable:"false"`
	ClientTelemetryMaxClientsInMemory         ParamItem `refreshable:"false"`
	ClientTelemetryRetainedWindows            ParamItem `refreshable:"false"`
}

func (p *rootCoordConfig) init(base *BaseTable) {
	p.DmlChannelNum = ParamItem{
		Key:          "rootCoord.dmlChannelNum",
		Version:      "2.0.0",
		DefaultValue: "16",
		Doc:          "The number of DML-Channels to create at the root coord startup.",
		Export:       true,
	}
	p.DmlChannelNum.Init(base.mgr)

	p.MaxPartitionNum = ParamItem{
		Key:          "rootCoord.maxPartitionNum",
		Version:      "2.0.0",
		DefaultValue: "1024",
		Doc: `The maximum number of partitions in each collection.
New partitions cannot be created if this parameter is set as 0 or 1.
Range: [0, INT64MAX]`,
		Export: true,
	}
	p.MaxPartitionNum.Init(base.mgr)

	p.MinSegmentSizeToEnableIndex = ParamItem{
		Key:          "rootCoord.minSegmentSizeToEnableIndex",
		Version:      "2.0.0",
		DefaultValue: "1024",
		Doc: `The minimum row count of a segment required for creating index.
Segments with smaller size than this parameter will not be indexed, and will be searched with brute force.`,
		Export: true,
	}
	p.MinSegmentSizeToEnableIndex.Init(base.mgr)

	p.EnableActiveStandby = ParamItem{
		Key:          "rootCoord.enableActiveStandby",
		Version:      "2.2.0",
		DefaultValue: "false",
		Export:       true,
		Doc: `Whether to enable active-standby mode for rootCoord. When enabled, a standby rootCoord
keeps its progress synchronized with the active one and takes over if the active instance fails.
In mixed-coordination deployments, mixCoord.enableActiveStandby takes precedence and falls
back to this key when unset.`,
	}
	p.EnableActiveStandby.Init(base.mgr)

	p.MaxDatabaseNum = ParamItem{
		Key:          "rootCoord.maxDatabaseNum",
		Version:      "2.3.0",
		DefaultValue: "64",
		Doc:          "Maximum number of database",
		Export:       true,
	}
	p.MaxDatabaseNum.Init(base.mgr)

	p.MaxGeneralCapacity = ParamItem{
		Key:          "rootCoord.maxGeneralCapacity",
		Version:      "2.3.5",
		DefaultValue: "65536",
		Doc:          "upper limit for the sum of of product of partitionNumber and shardNumber",
		Export:       true,
		Formatter: func(v string) string {
			if getAsInt(v) < 512 {
				return "512"
			}
			return v
		},
	}
	p.MaxGeneralCapacity.Init(base.mgr)

	p.GracefulStopTimeout = ParamItem{
		Key:          "rootCoord.gracefulStopTimeout",
		Version:      "2.3.7",
		DefaultValue: strconv.Itoa(DefaultCoordGracefulStopTimeout),
		Doc:          "seconds. force stop node without graceful stop",
		Export:       true,
	}
	p.GracefulStopTimeout.Init(base.mgr)

	p.UseLockScheduler = ParamItem{
		Key:          "rootCoord.useLockScheduler",
		Version:      "2.4.15",
		DefaultValue: "true",
		Doc:          "use lock to schedule the task",
		Export:       false,
	}
	p.UseLockScheduler.Init(base.mgr)

	p.DefaultDBProperties = ParamItem{
		Key:          "rootCoord.defaultDBProperties",
		Version:      "2.4.16",
		DefaultValue: "{}",
		Doc:          "default db properties, should be a json string",
		Export:       false,
	}
	p.DefaultDBProperties.Init(base.mgr)

	p.ClientTelemetryCleanupInterval = ParamItem{
		Key:          "rootCoord.clientTelemetry.cleanupInterval",
		Version:      "3.0.0",
		DefaultValue: "60",
		Doc:          "seconds. How often to sweep clients that stopped heartbeating and commands that expired.",
		Export:       true,
	}
	p.ClientTelemetryCleanupInterval.Init(base.mgr)

	p.ClientTelemetryInactiveClientThreshold = ParamItem{
		Key:          "rootCoord.clientTelemetry.inactiveClientThreshold",
		Version:      "3.0.0",
		DefaultValue: "600",
		Doc:          "seconds. How long a client may go without a heartbeat before it is dropped from memory entirely.",
		Export:       true,
	}
	p.ClientTelemetryInactiveClientThreshold.Init(base.mgr)

	p.ClientTelemetryClientStatusThreshold = ParamItem{
		Key:          "rootCoord.clientTelemetry.clientStatusThreshold",
		Version:      "3.0.0",
		DefaultValue: "60",
		Doc: `seconds. How long a client may go without a heartbeat before it is reported as inactive.
It is still kept, and still reported, until inactiveClientThreshold.`,
		Export: true,
	}
	p.ClientTelemetryClientStatusThreshold.Init(base.mgr)

	p.ClientTelemetryCommandCleanupTimeout = ParamItem{
		Key:          "rootCoord.clientTelemetry.commandCleanupTimeout",
		Version:      "3.0.0",
		DefaultValue: "10",
		Doc:          "seconds. Timeout for the etcd operations that remove expired client commands.",
		Export:       true,
	}
	p.ClientTelemetryCommandCleanupTimeout.Init(base.mgr)

	p.ClientTelemetryMaxMetricsPerClient = ParamItem{
		Key:          "rootCoord.clientTelemetry.maxMetricsPerClient",
		Version:      "3.0.0",
		DefaultValue: "1048576",
		Doc: `bytes. Largest metrics payload accepted from one client per heartbeat; anything beyond is truncated.
Zero removes the cap entirely, unlike the other limits here, where a non-positive value falls back to the default.`,
		Export: true,
	}
	p.ClientTelemetryMaxMetricsPerClient.Init(base.mgr)

	p.ClientTelemetryMaxOperationTypesPerClient = ParamItem{
		Key:          "rootCoord.clientTelemetry.maxOperationTypesPerClient",
		Version:      "3.0.0",
		DefaultValue: "100",
		Doc:          "Largest number of distinct operation types kept per client; anything beyond is truncated.",
		Export:       true,
	}
	p.ClientTelemetryMaxOperationTypesPerClient.Init(base.mgr)

	p.ClientTelemetryMaxClientsInMemory = ParamItem{
		Key:          "rootCoord.clientTelemetry.maxClientsInMemory",
		Version:      "3.0.0",
		DefaultValue: "100000",
		Doc:          "Largest number of clients tracked at once, so a misconfigured or malicious fleet cannot grow this memory without bound.",
		Export:       true,
	}
	p.ClientTelemetryMaxClientsInMemory.Init(base.mgr)

	p.ClientTelemetryRetainedWindows = ParamItem{
		Key:          "rootCoord.clientTelemetry.retainedWindows",
		Version:      "3.0.0",
		DefaultValue: "2",
		Doc: `How many heartbeat windows to keep per client.
A telemetry query is answered from the oldest window kept, so this is also how far the answer lags
the client and how many consecutive idle intervals it survives: at 2, one interval without traffic
cannot blank the view; at 3, two cannot. Each extra window is another copy of every operation and
per-collection breakdown for every connected client. Values below 1 are treated as the default.`,
		Export: true,
	}
	p.ClientTelemetryRetainedWindows.Init(base.mgr)
}

// /////////////////////////////////////////////////////////////////////////////
// --- proxy ---
type AccessLogConfig struct {
	Enable        ParamItem  `refreshable:"true"`
	MinioEnable   ParamItem  `refreshable:"false"`
	LocalPath     ParamItem  `refreshable:"false"`
	Filename      ParamItem  `refreshable:"false"`
	MaxSize       ParamItem  `refreshable:"false"`
	RotatedTime   ParamItem  `refreshable:"false"`
	MaxBackups    ParamItem  `refreshable:"false"`
	RemotePath    ParamItem  `refreshable:"false"`
	RemoteMaxTime ParamItem  `refreshable:"false"`
	Formatter     ParamGroup `refreshable:"false"`

	CacheSize          ParamItem `refreshable:"false"`
	CacheFlushInterval ParamItem `refreshable:"false"`
}

type proxyConfig struct {
	DefaultLoadPriority ParamItem `refreshable:"true"`

	// Alias  string
	SoPath ParamItem `refreshable:"false"`

	ExprParseCacheEnabled       ParamItem `refreshable:"false"`
	ExprParseCacheMaxEntries    ParamItem `refreshable:"false"`
	ExprParseCacheMaxBytes      ParamItem `refreshable:"false"`
	ExprParseCacheMaxEntryBytes ParamItem `refreshable:"false"`

	TimeTickInterval               ParamItem `refreshable:"false"`
	HealthCheckTimeout             ParamItem `refreshable:"true"`
	MsgStreamTimeTickBufSize       ParamItem `refreshable:"true"`
	MaxNameLength                  ParamItem `refreshable:"true"`
	MaxCollectionDescriptionLength ParamItem `refreshable:"true"`
	MaxSnapshotDescriptionLength   ParamItem `refreshable:"true"`
	MaxUsernameLength              ParamItem `refreshable:"true"`
	MaxUserDescriptionLength       ParamItem `refreshable:"true"`
	MinPasswordLength              ParamItem `refreshable:"true"`
	MaxPasswordLength              ParamItem `refreshable:"true"`
	MaxFieldNum                    ParamItem `refreshable:"true"`
	MaxVectorFieldNum              ParamItem `refreshable:"true"`
	MaxShardNum                    ParamItem `refreshable:"true"`
	// Shared by all membership_match kinds. There are no Bloom-named Go
	// fields: the old `proxy.maxBloomFilterSize` / `proxy.maxBloomFilterPlanSize`
	// YAML keys stay accepted through FallbackKeys in init(), which is where
	// deployment compatibility actually matters.
	MaxMembershipFilterSize     ParamItem `refreshable:"true"`
	MaxMembershipFilterPlanSize ParamItem `refreshable:"true"`

	MaxDimension                      ParamItem `refreshable:"true"`
	GinLogging                        ParamItem `refreshable:"false"`
	GinLogSkipPaths                   ParamItem `refreshable:"false"`
	MaxUserNum                        ParamItem `refreshable:"true"`
	MaxRoleNum                        ParamItem `refreshable:"true"`
	MaxRoleDescriptionLength          ParamItem `refreshable:"true"`
	NameValidationAllowedChars        ParamItem `refreshable:"true"`
	RoleNameValidationAllowedChars    ParamItem `refreshable:"true"`
	MaxTaskNum                        ParamItem `refreshable:"false"`
	EnableAutoLoad                    ParamItem `refreshable:"true"`
	EnableByteUsageMetrics            ParamItem `refreshable:"true"`
	PKUpdateEnabled                   ParamItem `refreshable:"false"`
	PKUpdateMaxPKCount                ParamItem `refreshable:"true"`
	DDLConcurrency                    ParamItem `refreshable:"true"`
	DCLConcurrency                    ParamItem `refreshable:"true"`
	ExecuteDQLMaxTaskNum              ParamItem `refreshable:"false"`
	ExecuteDQLMaxConcurrencyPerTask   ParamItem `refreshable:"true"`
	ShardLeaderCacheInterval          ParamItem `refreshable:"false"`
	ReplicaSelectionPolicy            ParamItem `refreshable:"true"`
	LatencyWeightedDecay              ParamItem `refreshable:"true"`
	LatencyWeightedMinShare           ParamItem `refreshable:"true"`
	HedgingEnabled                    ParamItem `refreshable:"true"`
	HedgingMinDelay                   ParamItem `refreshable:"true"`
	CheckQueryNodeHealthInterval      ParamItem `refreshable:"false"`
	CostMetricsExpireTime             ParamItem `refreshable:"false"`
	CheckWorkloadRequestNum           ParamItem `refreshable:"false"`
	WorkloadToleranceFactor           ParamItem `refreshable:"false"`
	WorkloadMetricSmoothingFactor     ParamItem `refreshable:"false"`
	RetryTimesOnReplica               ParamItem `refreshable:"true"`
	RetryTimesOnHealthCheck           ParamItem `refreshable:"true"`
	ReplicaBlacklistDuration          ParamItem `refreshable:"true"`
	ReplicaBlacklistCleanupInterval   ParamItem `refreshable:"true"`
	PartitionNameRegexp               ParamItem `refreshable:"true"`
	MustUsePartitionKey               ParamItem `refreshable:"true"`
	SkipAutoIDCheck                   ParamItem `refreshable:"true"`
	SkipPartitionKeyCheck             ParamItem `refreshable:"true"`
	ResolveAliasForPrivilege          ParamItem `refreshable:"true"`
	MaxVarCharLength                  ParamItem `refreshable:"false"`
	MaxTextLength                     ParamItem `refreshable:"false"`
	EnableBlobType                    ParamItem `refreshable:"false"`
	MaxBlobLength                     ParamItem `refreshable:"false"`
	MaxArrayCapacity                  ParamItem `refreshable:"true"`
	MaxIndexParamsSize                ParamItem `refreshable:"true"`
	MaxResultEntries                  ParamItem `refreshable:"true"`
	HybridSearchGroupSizeFactor       ParamItem `refreshable:"true"`
	EnableCachedServiceProvider       ParamItem `refreshable:"true"`
	EnableLocalCollectionVisibility   ParamItem `refreshable:"true"`
	MetaCacheFillTimeout              ParamItem `refreshable:"true"`
	MetaCacheEvictionEnabled          ParamItem `refreshable:"true"`
	MetaCacheMaxCollections           ParamItem `refreshable:"true"`
	MaxSearchAggregationResultEntries ParamItem `refreshable:"true"`
	MaterializeEnabled                ParamItem `refreshable:"true"`

	AccessLog AccessLogConfig

	// connection manager
	ConnectionCheckIntervalSeconds ParamItem `refreshable:"true"`
	ConnectionClientInfoTTLSeconds ParamItem `refreshable:"true"`
	MaxConnectionNum               ParamItem `refreshable:"true"`

	GracefulStopTimeout ParamItem `refreshable:"true"`

	SlowQuerySpanInSeconds     ParamItem `refreshable:"true"`
	QueryNodePoolingSize       ParamItem `refreshable:"false"`
	EnableReduceStream         ParamItem `refreshable:"true"`
	ReduceStreamChunkBytes     ParamItem `refreshable:"true"`
	ReduceStreamPreAllocFactor ParamItem `refreshable:"true"`

	HybridSearchRequeryPolicy     ParamItem `refreshable:"true"`
	SearchPlaceholderLogRateLimit ParamItem `refreshable:"true"`
	SearchPlaceholderLogMaxBytes  ParamItem `refreshable:"true"`
}

func positiveProxyLimitFormatter(defaultValue string) func(string) string {
	return func(v string) string {
		if getAsInt64(v) <= 0 {
			return defaultValue
		}
		return v
	}
}

func nonNegativeProxyLimitFormatter(defaultValue string) func(string) string {
	return func(v string) string {
		val, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil || val < 0 {
			return defaultValue
		}
		return strconv.FormatInt(val, 10)
	}
}

func (p *proxyConfig) init(base *BaseTable) {
	p.DefaultLoadPriority = ParamItem{
		Key:          "proxy.defaultLoadPriority",
		Version:      "3.1.0",
		DefaultValue: "HIGH",
		Doc:          "Default priority for LoadCollection and LoadPartitions when priority is omitted or blank. Set HIGH (default) or LOW on all proxies. Changes apply to subsequent requests. This affects preparation order. Segment and index loads still use HIGH.",
		Formatter: func(v string) string {
			switch strings.ToUpper(strings.TrimSpace(v)) {
			case "LOW":
				return "LOW"
			case "HIGH":
				return "HIGH"
			default:
				mlog.RatedWarn(context.TODO(), 1, "Invalid proxy.defaultLoadPriority, expected HIGH or LOW, using HIGH")
				return p.DefaultLoadPriority.DefaultValue
			}
		},
		Export: false,
	}
	p.DefaultLoadPriority.Init(base.mgr)

	p.ExprParseCacheEnabled = ParamItem{
		Key:          "proxy.exprParseCache.enabled",
		Version:      "3.0.6",
		DefaultValue: "true",
		Doc:          "Enable caching expression parse trees and parsing errors. These settings apply to all components using the expression parser, not only Proxy; each process maintains its own cache. Restart required; disabling the cache does not reject expressions.",
		Export:       true,
	}
	p.ExprParseCacheEnabled.Init(base.mgr)

	p.ExprParseCacheMaxEntries = ParamItem{
		Key:          "proxy.exprParseCache.maxEntries",
		Version:      "3.0.6",
		DefaultValue: "1024",
		Formatter:    positiveProxyLimitFormatter("1024"),
		Doc:          "Maximum number of cached expression parse trees and parsing errors per process. Non-positive or invalid values use 1024. Entries retain the existing 10-minute TTL. Restart required.",
		Export:       true,
	}
	p.ExprParseCacheMaxEntries.Init(base.mgr)

	p.ExprParseCacheMaxBytes = ParamItem{
		Key:          "proxy.exprParseCache.maxBytes",
		Version:      "3.0.6",
		DefaultValue: "67108864",
		Formatter:    positiveProxyLimitFormatter("67108864"),
		Doc:          "Maximum aggregate retained byte budget of cached expression parse trees and parsing errors per process. Non-positive or invalid values use 67108864 (64 MiB). Entries retain the existing maxEntries and 10-minute TTL bounds. Restart required.",
		Export:       true,
	}
	p.ExprParseCacheMaxBytes.Init(base.mgr)

	p.ExprParseCacheMaxEntryBytes = ParamItem{
		Key:          "proxy.exprParseCache.maxEntryBytes",
		Version:      "3.0.6",
		DefaultValue: "8388608",
		Formatter:    positiveProxyLimitFormatter("8388608"),
		Doc:          "Maximum estimated retained byte cost for a single expression parse cache entry. Non-positive or invalid values use 8388608 (8 MiB), clamped to proxy.exprParseCache.maxBytes. Larger expressions still parse normally without being cached. Restart required.",
		Export:       true,
	}
	p.ExprParseCacheMaxEntryBytes.Init(base.mgr)

	p.TimeTickInterval = ParamItem{
		Key:          "proxy.timeTickInterval",
		Version:      "2.2.0",
		DefaultValue: "200",
		PanicIfEmpty: true,
		Doc:          "The interval at which proxy synchronizes the time tick, unit: ms.",
		Export:       true,
	}
	p.TimeTickInterval.Init(base.mgr)

	p.HealthCheckTimeout = ParamItem{
		Key:          "proxy.healthCheckTimeout",
		FallbackKeys: []string{"proxy.healthCheckTimetout"},
		Version:      "2.3.0",
		DefaultValue: "3000",
		PanicIfEmpty: true,
		Doc:          "ms, the interval that to do component healthy check",
		Export:       true,
	}
	p.HealthCheckTimeout.Init(base.mgr)

	p.MsgStreamTimeTickBufSize = ParamItem{
		Key:          "proxy.msgStream.timeTick.bufSize",
		Version:      "2.2.0",
		DefaultValue: "512",
		PanicIfEmpty: true,
		Doc:          "The maximum number of messages can be buffered in the timeTick message stream of the proxy when producing messages.",
		Export:       true,
	}
	p.MsgStreamTimeTickBufSize.Init(base.mgr)

	p.MaxNameLength = ParamItem{
		Key:          "proxy.maxNameLength",
		DefaultValue: "255",
		Version:      "2.0.0",
		PanicIfEmpty: true,
		Doc:          "The maximum length of the name or alias that can be created in Milvus, including the collection name, collection alias, partition name, and field name.",
		Export:       true,
	}
	p.MaxNameLength.Init(base.mgr)

	p.MaxCollectionDescriptionLength = ParamItem{
		Key:          "proxy.maxCollectionDescriptionLength",
		DefaultValue: "1024",
		Version:      "2.6.0",
		PanicIfEmpty: true,
		Doc:          "The maximum byte length of a collection description accepted by CreateCollection and AlterCollection. Existing collection metadata is not revalidated, but restore or replication flows that recreate a collection through CreateCollection must satisfy this limit or raise it first.",
		Export:       true,
	}
	p.MaxCollectionDescriptionLength.Init(base.mgr)

	p.MaxSnapshotDescriptionLength = ParamItem{
		Key:          "proxy.maxSnapshotDescriptionLength",
		DefaultValue: "1024",
		Version:      "3.0.5",
		PanicIfEmpty: true,
		Doc:          "The maximum byte length of a snapshot description accepted by CreateSnapshot. Enforced by Proxy. Existing snapshot descriptions are not revalidated or truncated.",
		Export:       false,
	}
	p.MaxSnapshotDescriptionLength.Init(base.mgr)

	p.MinPasswordLength = ParamItem{
		Key:          "proxy.minPasswordLength",
		DefaultValue: "6",
		Version:      "2.0.0",
		PanicIfEmpty: true,
		Sensitivity:  NonSensitive,
	}
	p.MinPasswordLength.Init(base.mgr)

	p.MaxUsernameLength = ParamItem{
		Key:          "proxy.maxUsernameLength",
		DefaultValue: "32",
		Version:      "2.0.0",
		PanicIfEmpty: true,
	}
	p.MaxUsernameLength.Init(base.mgr)

	p.MaxUserDescriptionLength = ParamItem{
		Key:          "proxy.maxUserDescriptionLength",
		DefaultValue: "1024",
		Version:      "2.6.19",
		PanicIfEmpty: true,
	}
	p.MaxUserDescriptionLength.Init(base.mgr)

	p.MaxPasswordLength = ParamItem{
		Key:          "proxy.maxPasswordLength",
		DefaultValue: "72", // bcrypt max length
		Version:      "2.0.0",
		Sensitivity:  NonSensitive,
		Formatter: func(v string) string {
			n := getAsInt(v)
			if n <= 0 || n > 72 {
				return "72"
			}
			return v
		},
		PanicIfEmpty: true,
	}
	p.MaxPasswordLength.Init(base.mgr)

	p.MaxFieldNum = ParamItem{
		Key:          "proxy.maxFieldNum",
		DefaultValue: "256",
		Version:      "2.0.0",
		PanicIfEmpty: true,
		Doc:          "The maximum number of field can be created when creating in a collection. It is strongly DISCOURAGED to set maxFieldNum >= 256.",
		Export:       true,
	}
	p.MaxFieldNum.Init(base.mgr)

	p.MaxVectorFieldNum = ParamItem{
		Key:          "proxy.maxVectorFieldNum",
		Version:      "2.4.0",
		DefaultValue: "10",
		PanicIfEmpty: true,
		Doc:          "The maximum number of vector fields that can be specified in a collection",
		Export:       true,
	}
	p.MaxVectorFieldNum.Init(base.mgr)

	if p.MaxVectorFieldNum.GetAsInt() <= 0 {
		panic("Maximum number of vector fields in a collection can't be negative")
	}

	p.MaxShardNum = ParamItem{
		Key:          "proxy.maxShardNum",
		DefaultValue: "16",
		Version:      "2.0.0",
		PanicIfEmpty: true,
		Doc:          "The maximum number of shards can be created when creating in a collection.",
		Export:       true,
	}
	p.MaxShardNum.Init(base.mgr)

	p.MaxMembershipFilterSize = ParamItem{
		Key: "proxy.maxMembershipFilterSize",
		FallbackKeys: []string{
			// The bloom key was the released predecessor. The roaring key existed
			// on development branches before the two per-blob limits were unified;
			// accepting it is harmless and preserves those deployments too.
			"proxy.maxBloomFilterSize",
			"proxy.maxRoaringFilterSize",
		},
		// 64 MiB. Budgets one membership-filter body; the fixed 32-byte header is
		// allowed on top. Bloom SBBF bodies are powers of two, so
		// any value in [64 MiB, 128 MiB) admits the same Bloom filters; 64 MiB is
		// chosen as the smallest of those values.
		//
		// A 64 MiB body admits ~48.6M int64 members at the default fpr=0.005 and
		// ~55.4M at fpr=0.01. Raised from 32 MiB (~24M members) so 50M-member
		// filters become expressible — but only at a raised fpr: 50M at the
		// default 0.005 wants 65.77 MiB of bits, and the power-of-two round-up
		// takes that to a 128 MiB body. The smallest fpr that keeps 50M inside
		// 64 MiB is ~0.0058; oversizedBlobHint computes that bound per request
		// and reports it in the rejection.
		DefaultValue: "67108864",
		Version:      "3.0.0",
		Doc: "The maximum byte size of one client pre-built membership_match filter body accepted " +
			"by the proxy (the fixed 32-byte header is allowed " +
			"on top). The blob is embedded into the query plan and fanned out to every QueryNode, " +
			"so this bounds per-membership-filter memory/network amplification. Must not exceed the format " +
			"cap (128 MiB). Bloom SBBF bodies are powers of two, so the default admits bodies " +
			"up to 64 MiB: ~48.6M int64 members at the default fpr=0.005, ~55.4M at fpr=0.01. " +
			"Raising the member count past a tier boundary requires raising the fpr too, not " +
			"only this limit. Roaring filters remain independently limited to 262144 high " +
			"containers and a 64 MiB decoded-memory estimate per filter. A value set of 64 MiB " +
			"holds 8.4M integers or about 1.7M strings of 36 bytes. Keep " +
			"proxy.grpc.serverMaxRecvSize above this plus the rest of the request.",
		Export: true,
	}
	p.MaxMembershipFilterSize.Init(base.mgr)

	p.MaxMembershipFilterPlanSize = ParamItem{
		Key:          "proxy.maxMembershipFilterPlanSize",
		DefaultValue: strconv.Itoa(DefaultMaxMembershipFilterPlanSize),
		FallbackKeys: []string{"proxy.maxBloomFilterPlanSize"},
		Version:      "3.0.0",
		Doc: "The request-wide large-filter budget in bytes. It independently limits the aggregate " +
			"serialized size of membership-filter-bearing plans, " +
			"and the aggregate estimated decoded size of Roaring filters. The proxy " +
			"checks assembled plans with proto.Size before proto.Marshal, and hybrid sub-searches and scorer " +
			"filters share the applicable totals. It does not cover the memory that segcore needs for a value set, " +
			"which can be up to ten times the size of the set. Must be positive; invalid values fall back to 128 MiB.",
		Export:       true,
		PanicIfEmpty: true,
		Formatter: func(v string) string {
			if n, err := strconv.Atoi(v); err != nil || n <= 0 {
				return strconv.Itoa(DefaultMaxMembershipFilterPlanSize)
			}
			return v
		},
	}
	p.MaxMembershipFilterPlanSize.Init(base.mgr)

	p.MaxDimension = ParamItem{
		Key:          "proxy.maxDimension",
		DefaultValue: "32768",
		Version:      "2.0.0",
		PanicIfEmpty: true,
		Doc:          "The maximum number of dimensions of a vector can have when creating in a collection.",
		Export:       true,
	}
	p.MaxDimension.Init(base.mgr)

	p.MaxTaskNum = ParamItem{
		Key:          "proxy.maxTaskNum",
		Version:      "2.2.0",
		DefaultValue: "1024",
		Doc:          "The maximum number of tasks in the task queue of the proxy.",
		Export:       true,
	}
	p.MaxTaskNum.Init(base.mgr)

	p.EnableAutoLoad = ParamItem{
		Key:          "proxy.enableAutoLoad",
		Version:      "3.0.0",
		DefaultValue: "false",
		Doc:          "whether to automatically load an unloaded collection before DQL requests and before writes that read existing rows",
		Export:       true,
	}
	p.EnableAutoLoad.Init(base.mgr)

	p.EnableByteUsageMetrics = ParamItem{
		Key:          "proxy.enableByteUsageMetrics",
		Version:      "3.1.0",
		DefaultValue: "false",
		Doc:          "Publish logical read and write byte counters without a request usage reporter. Metered reads use batch reduction and require column size statistics.",
		Export:       true,
	}
	p.EnableByteUsageMetrics.Init(base.mgr)

	p.PKUpdateEnabled = ParamItem{
		Key:          "proxy.pkUpdate.enabled",
		Version:      "3.0.0",
		DefaultValue: "false",
		Doc:          "Admit new literal PK-update requests. Disabling admission does not disable replay, materialization, CDC or reads of accepted updates. Requires compatible consumers and a restart to take effect.",
		Forbidden:    true,
		Export:       false,
	}
	p.PKUpdateEnabled.Init(base.mgr)

	p.PKUpdateMaxPKCount = ParamItem{
		Key:          "proxy.pkUpdate.maxPkCount",
		Version:      "3.0.0",
		DefaultValue: "10000",
		Doc:          "Maximum submitted PK count per update request, including duplicates and all VChannels. Must be positive; invalid values fall back to 10000. Message byte limits apply independently.",
		Export:       false,
		Formatter:    positiveProxyLimitFormatter("10000"),
	}
	p.PKUpdateMaxPKCount.Init(base.mgr)

	p.DDLConcurrency = ParamItem{
		Key:          "proxy.ddlConcurrency",
		Version:      "2.5.0",
		DefaultValue: "16",
		Doc:          "The concurrent execution number of DDL at proxy.",
		Export:       true,
	}
	p.DDLConcurrency.Init(base.mgr)

	p.DCLConcurrency = ParamItem{
		Key:          "proxy.dclConcurrency",
		Version:      "2.5.0",
		DefaultValue: "16",
		Doc:          "The concurrent execution number of DCL at proxy.",
		Export:       true,
	}
	p.DCLConcurrency.Init(base.mgr)

	p.ExecuteDQLMaxTaskNum = ParamItem{
		Key:          "proxy.executeDQL.maxTaskNum",
		Version:      "3.1.0",
		DefaultValue: "64",
		Formatter:    positiveProxyLimitFormatter("64"),
		Doc:          "The maximum number of concurrent workers and waiting batches in the ExecuteDQL scheduler queue.",
		Export:       true,
	}
	p.ExecuteDQLMaxTaskNum.Init(base.mgr)

	p.ExecuteDQLMaxConcurrencyPerTask = ParamItem{
		Key:          "proxy.executeDQL.maxConcurrencyPerTask",
		Version:      "3.1.0",
		DefaultValue: "16",
		Doc:          "Maximum number of active Search items per ExecuteDQL batch, capped by proxy.executeDQL.maxTaskNum. Values below 1 use 1.",
		Export:       true,
	}
	p.ExecuteDQLMaxConcurrencyPerTask.Init(base.mgr)

	p.GinLogging = ParamItem{
		Key:          "proxy.ginLogging",
		Version:      "2.2.0",
		DefaultValue: "true",
		Doc: `Whether to produce gin logs.\n
please adjust in embedded Milvus: false`,
		Export: true,
	}
	p.GinLogging.Init(base.mgr)

	p.GinLogSkipPaths = ParamItem{
		Key:          "proxy.ginLogSkipPaths",
		Version:      "2.3.0",
		DefaultValue: "/",
		Doc:          "skip url path for gin log",
		Export:       true,
	}
	p.GinLogSkipPaths.Init(base.mgr)

	p.MaxUserNum = ParamItem{
		Key:          "proxy.maxUserNum",
		DefaultValue: "100",
		Version:      "2.0.0",
		PanicIfEmpty: true,
	}
	p.MaxUserNum.Init(base.mgr)

	p.MaxRoleNum = ParamItem{
		Key:          "proxy.maxRoleNum",
		DefaultValue: "10",
		Version:      "2.0.0",
		PanicIfEmpty: true,
	}
	p.MaxRoleNum.Init(base.mgr)

	p.MaxRoleDescriptionLength = ParamItem{
		Key:          "proxy.maxRoleDescriptionLength",
		DefaultValue: "1024",
		Version:      "3.0.0",
		PanicIfEmpty: true,
		Doc:          "Maximum role description length in bytes.",
		Export:       true,
	}
	p.MaxRoleDescriptionLength.Init(base.mgr)

	p.NameValidationAllowedChars = ParamItem{
		Key:          "proxy.nameValidation.allowedChars",
		DefaultValue: "$",
		Doc:          "Additional characters allowed in names beyond underscores, letters and numbers. To allow hyphens in names, add '-' here.",
		Export:       true,
	}
	p.NameValidationAllowedChars.Init(base.mgr)

	p.RoleNameValidationAllowedChars = ParamItem{
		Key:          "proxy.roleNameValidation.allowedChars",
		DefaultValue: "$",
		Doc:          "Additional characters allowed in role names beyond underscores, letters and numbers. Add '-' to allow hyphens in role names.",
		Export:       true,
	}
	p.RoleNameValidationAllowedChars.Init(base.mgr)

	p.SoPath = ParamItem{
		Key:          "proxy.soPath",
		Version:      "2.2.0",
		DefaultValue: "",
	}
	p.SoPath.Init(base.mgr)

	p.AccessLog.Enable = ParamItem{
		Key:          "proxy.accessLog.enable",
		Version:      "2.2.0",
		DefaultValue: "false",
		Doc:          "Whether to enable the access log feature.",
		Export:       true,
	}
	p.AccessLog.Enable.Init(base.mgr)

	p.AccessLog.MinioEnable = ParamItem{
		Key:          "proxy.accessLog.minioEnable",
		Version:      "2.2.0",
		DefaultValue: "false",
		Doc:          "Whether to upload local access log files to MinIO. This parameter can be specified when proxy.accessLog.filename is not empty.",
		Export:       true,
	}
	p.AccessLog.MinioEnable.Init(base.mgr)

	p.AccessLog.LocalPath = ParamItem{
		Key:          "proxy.accessLog.localPath",
		Version:      "2.2.0",
		DefaultValue: "/tmp/milvus_access",
		Doc:          "The local folder path where the access log file is stored. This parameter can be specified when proxy.accessLog.filename is not empty.",
		Export:       true,
	}
	p.AccessLog.LocalPath.Init(base.mgr)

	p.AccessLog.Filename = ParamItem{
		Key:          "proxy.accessLog.filename",
		Version:      "2.2.0",
		DefaultValue: "",
		Doc:          "The name of the access log file. If you leave this parameter empty, access logs will be printed to stdout.",
		Export:       true,
	}
	p.AccessLog.Filename.Init(base.mgr)

	p.AccessLog.MaxSize = ParamItem{
		Key:          "proxy.accessLog.maxSize",
		Version:      "2.2.0",
		DefaultValue: "64",
		Doc:          "The maximum size allowed for a single access log file. If the log file size reaches this limit, a rotation process will be triggered. This process seals the current access log file, creates a new log file, and clears the contents of the original log file. Unit: MB.",
		Export:       true,
	}
	p.AccessLog.MaxSize.Init(base.mgr)

	p.AccessLog.CacheSize = ParamItem{
		Key:          "proxy.accessLog.cacheSize",
		Version:      "2.3.2",
		DefaultValue: "0",
		Doc:          "Size of log of write cache, in byte. (Close write cache if size was 0)",
		Export:       true,
	}
	p.AccessLog.CacheSize.Init(base.mgr)

	p.AccessLog.CacheFlushInterval = ParamItem{
		Key:          "proxy.accessLog.cacheFlushInterval",
		Version:      "2.4.0",
		DefaultValue: "3",
		Doc:          "time interval of auto flush write cache, in seconds. (Close auto flush if interval was 0)",
		Export:       true,
	}
	p.AccessLog.CacheFlushInterval.Init(base.mgr)

	p.AccessLog.MaxBackups = ParamItem{
		Key:          "proxy.accessLog.maxBackups",
		Version:      "2.2.0",
		DefaultValue: "8",
		Doc:          "The maximum number of sealed access log files that can be retained. If the number of sealed access log files exceeds this limit, the oldest one will be deleted.",
	}
	p.AccessLog.MaxBackups.Init(base.mgr)

	p.AccessLog.RotatedTime = ParamItem{
		Key:          "proxy.accessLog.rotatedTime",
		Version:      "2.2.0",
		DefaultValue: "0",
		Doc:          "The maximum time interval allowed for rotating a single access log file. Upon reaching the specified time interval, a rotation process is triggered, resulting in the creation of a new access log file and sealing of the previous one. Unit: seconds",
		Export:       true,
	}
	p.AccessLog.RotatedTime.Init(base.mgr)

	p.AccessLog.RemotePath = ParamItem{
		Key:          "proxy.accessLog.remotePath",
		Version:      "2.2.0",
		DefaultValue: "access_log/",
		Doc:          "The path of the object storage for uploading access log files.",
		Export:       true,
	}
	p.AccessLog.RemotePath.Init(base.mgr)

	p.AccessLog.RemoteMaxTime = ParamItem{
		Key:          "proxy.accessLog.remoteMaxTime",
		Version:      "2.2.0",
		DefaultValue: "0",
		Doc:          "The time interval allowed for uploading access log files. If the upload time of a log file exceeds this interval, the file will be deleted. Setting the value to 0 disables this feature.",
		Export:       true,
	}
	p.AccessLog.RemoteMaxTime.Init(base.mgr)

	p.AccessLog.Formatter = ParamGroup{
		KeyPrefix: "proxy.accessLog.formatters.",
		Version:   "2.3.4",
		Export:    true,
		Doc:       "Access log formatters for specified methods, if not set, use the base formatter.",
	}
	p.AccessLog.Formatter.Init(base.mgr)

	p.ShardLeaderCacheInterval = ParamItem{
		Key:          "proxy.shardLeaderCacheInterval",
		Version:      "2.2.4",
		DefaultValue: "3",
		Doc:          "time interval to update shard leader cache, in seconds",
	}
	p.ShardLeaderCacheInterval.Init(base.mgr)

	p.ReplicaSelectionPolicy = ParamItem{
		Key:          "proxy.replicaSelectionPolicy",
		Version:      "2.3.0",
		DefaultValue: "latency_weighted",
		Doc:          "Replica selection policy: round_robin, look_aside, refined_look_aside, or latency_weighted. Live changes apply to new shard requests. QueryView uses its existing round-robin router unless latency_weighted is selected.",
		Export:       true,
	}
	p.ReplicaSelectionPolicy.Init(base.mgr)

	p.LatencyWeightedDecay = ParamItem{
		Key: "proxy.latencyWeighted.decay", DefaultValue: "10s", Version: "3.0.0",
		Doc: "Time constant of the exponential decay for replica latency samples and failure penalties.", Export: true,
	}
	p.LatencyWeightedDecay.Init(base.mgr)

	p.LatencyWeightedMinShare = ParamItem{
		Key: "proxy.latencyWeighted.minShare", DefaultValue: "0.001", Version: "3.0.0",
		Doc: "Minimum selection share of each eligible replica so slow or recovering replicas keep being probed.", Export: true,
	}
	p.LatencyWeightedMinShare.Init(base.mgr)

	p.HedgingEnabled = ParamItem{
		Key: "proxy.hedging.enabled", DefaultValue: "true", Version: "3.0.0",
		Doc: "Enable hedged Search/Query attempts across replicas, independent of proxy.replicaSelectionPolicy. Sends at most one hedge per shard request across all retry rounds.", Export: true,
	}
	p.HedgingEnabled.Init(base.mgr)

	p.HedgingMinDelay = ParamItem{
		Key: "proxy.hedging.minDelay", DefaultValue: "200ms", Version: "3.0.0",
		Doc: "Minimum wait before dispatching a hedged attempt; actual delay is max(minDelay, recent p99 latency).", Export: true,
	}
	p.HedgingMinDelay.Init(base.mgr)

	p.CheckQueryNodeHealthInterval = ParamItem{
		Key:          "proxy.checkQueryNodeHealthInterval",
		Version:      "2.3.0",
		DefaultValue: "1000",
		Doc:          "time interval to check health for query node, in ms",
	}
	p.CheckQueryNodeHealthInterval.Init(base.mgr)

	p.CostMetricsExpireTime = ParamItem{
		Key:          "proxy.costMetricsExpireTime",
		Version:      "2.3.0",
		DefaultValue: "1000",
		Doc:          "expire time for query node cost metrics, in ms",
	}
	p.CostMetricsExpireTime.Init(base.mgr)

	p.CheckWorkloadRequestNum = ParamItem{
		Key:          "proxy.checkWorkloadRequestNum",
		Version:      "2.4.12",
		DefaultValue: "10",
		Doc:          "after every requestNum requests has been assigned, try to check workload for query node",
	}
	p.CheckWorkloadRequestNum.Init(base.mgr)

	p.WorkloadToleranceFactor = ParamItem{
		Key:          "proxy.workloadToleranceFactor",
		Version:      "2.4.12",
		DefaultValue: "0.1",
		Doc: `tolerance factor for query node workload difference, default to 10%, which means if query node's workload diff is higher than this factor,
		proxy will compute each querynode's workload score, and assign request to the lowest workload node; otherwise, it will assign request to the node by round robin`,
	}
	p.WorkloadToleranceFactor.Init(base.mgr)

	p.WorkloadMetricSmoothingFactor = ParamItem{
		Key:          "proxy.workloadMetricSmoothingFactor",
		Version:      "3.0.4",
		DefaultValue: "0.2",
		Doc:          "EWMA smoothing factor for query node cost metrics used by refined_look_aside replica selection. Lower value smooths more but reacts slower; range (0,1].",
	}
	p.WorkloadMetricSmoothingFactor.Init(base.mgr)

	p.RetryTimesOnReplica = ParamItem{
		Key:          "proxy.retryTimesOnReplica",
		Version:      "2.3.0",
		DefaultValue: "5",
		Doc:          "retry times on each replica",
	}
	p.RetryTimesOnReplica.Init(base.mgr)

	p.RetryTimesOnHealthCheck = ParamItem{
		Key:          "proxy.retryTimesOnHealthCheck",
		Version:      "2.3.0",
		DefaultValue: "3",
		Doc:          "set query node unavailable on proxy when heartbeat failures reach this limit",
	}
	p.RetryTimesOnHealthCheck.Init(base.mgr)

	p.ReplicaBlacklistDuration = ParamItem{
		Key:          "proxy.replicaBlacklistDuration",
		Version:      "2.6.8",
		DefaultValue: "30s",
		Doc:          "The duration a replica is blacklisted after a query failure, in seconds",
	}
	p.ReplicaBlacklistDuration.Init(base.mgr)

	p.ReplicaBlacklistCleanupInterval = ParamItem{
		Key:          "proxy.replicaBlacklistCleanupInterval",
		Version:      "2.6.8",
		DefaultValue: "10s",
		Doc:          "The interval to cleanup expired entries from the replica blacklist, in seconds",
	}
	p.ReplicaBlacklistCleanupInterval.Init(base.mgr)

	p.PartitionNameRegexp = ParamItem{
		Key:          "proxy.partitionNameRegexp",
		Version:      "2.3.4",
		DefaultValue: "false",
		Doc:          "switch for whether proxy shall use partition name as regexp when searching",
	}
	p.PartitionNameRegexp.Init(base.mgr)

	p.MustUsePartitionKey = ParamItem{
		Key:          "proxy.mustUsePartitionKey",
		Version:      "2.4.1",
		DefaultValue: "false",
		Doc:          "switch for whether proxy must use partition key for the collection",
		Export:       true,
	}
	p.MustUsePartitionKey.Init(base.mgr)

	p.SkipAutoIDCheck = ParamItem{
		Key:          "proxy.skipAutoIDCheck",
		Version:      "2.4.1",
		DefaultValue: "false",
		Doc:          "switch for whether proxy shall skip auto id check when inserting data",
	}
	p.SkipAutoIDCheck.Init(base.mgr)

	p.SkipPartitionKeyCheck = ParamItem{
		Key:          "proxy.skipPartitionKeyCheck",
		Version:      "2.4.1",
		DefaultValue: "false",
		Doc:          "switch for whether proxy shall skip partition key check when inserting data",
	}
	p.SkipPartitionKeyCheck.Init(base.mgr)

	p.ResolveAliasForPrivilege = ParamItem{
		Key:          "proxy.resolveAliasForPrivilege",
		Version:      "2.6.9",
		DefaultValue: "true",
		Doc:          "switch for whether proxy shall resolve alias to actual collection name during RBAC privilege checks",
		Export:       true,
	}
	p.ResolveAliasForPrivilege.Init(base.mgr)

	p.MaxVarCharLength = ParamItem{
		Key:          "proxy.maxVarCharLength",
		Version:      "2.4.19",            // hotfix
		DefaultValue: strconv.Itoa(65535), // 64K
		Doc:          "maximum number of characters for a varchar field; this value is overridden by the value in a pre-existing schema if applicable",
	}
	p.MaxVarCharLength.Init(base.mgr)

	p.MaxTextLength = ParamItem{
		Key:          "proxy.maxTextLength",
		Version:      "3.0.0",
		DefaultValue: strconv.Itoa(2 * 1024 * 1024), // 2M
		Doc:          "maximum number of characters for a row of the text field",
	}
	p.MaxTextLength.Init(base.mgr)

	p.EnableBlobType = ParamItem{
		Key:          "proxy.enableBlobType",
		Version:      "3.1.0",
		DefaultValue: "false",
		Doc:          "Experimental: allow BLOB fields in collection schemas",
		Export:       false,
	}
	p.EnableBlobType.Init(base.mgr)

	p.MaxBlobLength = ParamItem{
		Key:          "proxy.maxBlobLength",
		Version:      "3.1.0",
		DefaultValue: strconv.Itoa(65535), // 64K
		Doc:          "Experimental: upper bound in bytes for the max_length of a BLOB field",
		Export:       false,
	}
	p.MaxBlobLength.Init(base.mgr)

	p.MaxArrayCapacity = ParamItem{
		Key:          "proxy.maxArrayCapacity",
		Version:      "2.6.19",
		DefaultValue: "4096",
		PanicIfEmpty: true,
		Doc:          "maximum number of elements in an array field for a single row",
		Export:       true,
		Formatter: func(v string) string {
			if getAsInt64(v) <= 0 {
				return "4096"
			}
			return v
		},
	}
	p.MaxArrayCapacity.Init(base.mgr)

	p.MaxIndexParamsSize = ParamItem{
		Key:          "proxy.maxIndexParamsSize",
		Version:      "3.0.0",
		DefaultValue: strconv.Itoa(100 * 1024),
		Doc:          "maximum total size of index params in bytes for create index requests",
		Export:       true,
	}
	p.MaxIndexParamsSize.Init(base.mgr)

	p.MaxResultEntries = ParamItem{
		Key:          "proxy.maxResultEntries",
		Version:      "2.6.0",
		DefaultValue: "-1",
		Doc: `maximum number of result entries, typically Nq * TopK * GroupSize. 
It costs additional memory and time to process a large number of result entries. 
If the number of result entries exceeds this limit, the search will be rejected.
Disabled if the value is less or equal to 0.`,
		Export: true,
	}
	p.MaxResultEntries.Init(base.mgr)

	p.HybridSearchGroupSizeFactor = ParamItem{
		Key:          "proxy.hybridSearchGroupSizeFactor",
		Version:      "3.1.0",
		DefaultValue: "3",
		Doc: `In a hybrid search with group_by, each sub-search keeps up to group_size * hybridSearchGroupSizeFactor entities per group.
The final result still returns group_size entities per group, and strict_group_size still fills each group to group_size.
Keeping more entities per group lets the reranker see the score of an entity on every route, instead of losing it
because the route kept a different entity of the same group. Values less than 1 are treated as 1.`,
		Export: true,
	}
	p.HybridSearchGroupSizeFactor.Init(base.mgr)

	p.MaxSearchAggregationResultEntries = ParamItem{
		Key:          "proxy.maxSearchAggregationResultEntries",
		Version:      "3.0.0",
		DefaultValue: "10000",
		Doc: `maximum number of SearchAggregation result entries, calculated as Nq * DerivedTopK * DerivedGroupSize.
DerivedTopK is the product of all aggregation level sizes. DerivedGroupSize is the max top_hits size across all levels, or 1 when top_hits is absent.
If the number of derived result entries exceeds this limit, the search aggregation request will be rejected.
Disabled if the value is less or equal to 0.`,
		Export: true,
	}
	p.MaxSearchAggregationResultEntries.Init(base.mgr)

	// Materialize needs every node to serve the new RPCs; operators turn it
	// on after the rolling upgrade (design doc 20261019 section 8).
	p.MaterializeEnabled = ParamItem{
		Key:          "proxy.materialize.enabled",
		Version:      "3.1.0",
		DefaultValue: "false",
		Export:       false,
		Doc: "Whether search requery uses the Materialize RPC. " +
			"Turn on only after every node is upgraded; downgrading a cluster with it on may return errors. " +
			"It is independent of common.interface.zeroCopy: Materialize requests always use the Arrow retrieve path " +
			"on QueryNodes, and zeroCopy keeps governing only the Query path.",
	}
	p.MaterializeEnabled.Init(base.mgr)

	p.EnableCachedServiceProvider = ParamItem{
		Key:          "proxy.enableCachedServiceProvider",
		Version:      "2.6.0",
		DefaultValue: "true",
		Doc:          "enable cached service provider",
	}
	p.EnableCachedServiceProvider.Init(base.mgr)
	p.EnableLocalCollectionVisibility = ParamItem{
		Key:          "proxy.enableLocalCollectionVisibility",
		Version:      "3.0.4",
		DefaultValue: "false",
		Doc:          "Experimental: enable RBAC collection visibility projection on RootCoord and local checks on Proxy. Keep disabled until snapshot consistency rollout is complete; enabling requires a full policy refresh.",
		Export:       false,
	}
	p.EnableLocalCollectionVisibility.Init(base.mgr)
	p.MetaCacheFillTimeout = ParamItem{
		Key:          "proxy.metaCacheFillTimeout",
		Version:      "3.0.7",
		DefaultValue: "60",
		Doc:          "Maximum time in seconds for the RPCs of one Proxy metadata cache fill. A shorter caller deadline takes precedence.",
		Formatter: func(v string) string {
			if getAsDuration(v, time.Second) <= 0 {
				return p.MetaCacheFillTimeout.DefaultValue
			}
			return v
		},
		Export: false,
	}
	p.MetaCacheFillTimeout.Init(base.mgr)
	p.MetaCacheEvictionEnabled = ParamItem{
		Key:          "proxy.metaCache.evictionEnabled",
		Version:      "3.1.0",
		DefaultValue: "false",
		Doc:          "Enable bounded S3-FIFO eviction for Proxy MetaCache. Set to false to roll back immediately to unbounded caching.",
		Export:       false,
	}
	p.MetaCacheEvictionEnabled.Init(base.mgr)
	p.MetaCacheMaxCollections = ParamItem{
		Key:          "proxy.metaCache.maxCollections",
		Version:      "3.1.0",
		DefaultValue: "100000",
		Doc:          "Maximum number of collection entries cached in Proxy MetaCache when evictionEnabled is true. Set to 0 to disable the collection count limit.",
		Formatter:    nonNegativeProxyLimitFormatter("100000"),
		Export:       false,
	}
	p.MetaCacheMaxCollections.Init(base.mgr)
	p.GracefulStopTimeout = ParamItem{
		Key:          "proxy.gracefulStopTimeout",
		Version:      "2.3.7",
		DefaultValue: strconv.Itoa(DefaultProxyGracefulStopTimeout),
		Doc:          "seconds. force stop node without graceful stop",
		Export:       true,
	}
	p.GracefulStopTimeout.Init(base.mgr)

	p.ConnectionCheckIntervalSeconds = ParamItem{
		Key:          "proxy.connectionCheckIntervalSeconds",
		Version:      "2.3.11",
		Doc:          "the interval time(in seconds) for connection manager to scan inactive client info",
		DefaultValue: "120",
		Export:       true,
	}
	p.ConnectionCheckIntervalSeconds.Init(base.mgr)

	p.ConnectionClientInfoTTLSeconds = ParamItem{
		Key:          "proxy.connectionClientInfoTTLSeconds",
		Version:      "2.3.11",
		Doc:          "inactive client info TTL duration, in seconds",
		DefaultValue: "86400",
		Export:       true,
	}
	p.ConnectionClientInfoTTLSeconds.Init(base.mgr)

	p.MaxConnectionNum = ParamItem{
		Key:          "proxy.maxConnectionNum",
		Version:      "2.3.11",
		Doc:          "the max client info numbers that proxy should manage, avoid too many client infos",
		DefaultValue: "10000",
		Export:       true,
	}
	p.MaxConnectionNum.Init(base.mgr)

	p.SlowQuerySpanInSeconds = ParamItem{
		Key:          "proxy.slowQuerySpanInSeconds",
		Version:      "2.3.11",
		Doc:          "threshold for slow query detection in seconds. For Search/HybridSearch requests, the time is divided by nq for more accurate per-query measurement. Triggers slow log, WebUI display, and metrics.",
		DefaultValue: "1",
		Export:       true,
	}
	p.SlowQuerySpanInSeconds.Init(base.mgr)

	p.QueryNodePoolingSize = ParamItem{
		Key:          "proxy.queryNodePooling.size",
		Version:      "2.4.7",
		Doc:          "the size for shardleader(querynode) client pool",
		DefaultValue: "10",
		Export:       true,
	}
	p.QueryNodePoolingSize.Init(base.mgr)

	p.SearchPlaceholderLogRateLimit = ParamItem{
		Key:          "proxy.searchPlaceholderLogRateLimit",
		Version:      "3.0.6",
		Doc:          "The maximum number of search placeholder preview info log entries per second per Proxy process, shared by Search and HybridSearch. One entry covers one request. Non-positive, invalid or non-finite values disable logging.",
		DefaultValue: "0",
		Export:       false,
		Formatter: func(value string) string {
			limit, err := strconv.ParseFloat(value, 64)
			if err != nil || math.IsNaN(limit) || math.IsInf(limit, 0) {
				return "0"
			}
			return value
		},
	}
	p.SearchPlaceholderLogRateLimit.Init(base.mgr)

	const defaultSearchPlaceholderLogMaxBytes = "16384"
	p.SearchPlaceholderLogMaxBytes = ParamItem{
		Key:          "proxy.searchPlaceholderLogMaxBytes",
		Version:      "3.0.6",
		Doc:          "Maximum bytes in the combined search placeholder preview per log entry, including summaries, quoted text and truncation markers, before the log encoder escapes the field. Each placeholder shows only the first query. Invalid or non-positive values use the default of 16384 bytes.",
		DefaultValue: defaultSearchPlaceholderLogMaxBytes,
		Export:       false,
		Formatter: func(value string) string {
			size, err := strconv.Atoi(value)
			if err != nil || size <= 0 {
				return defaultSearchPlaceholderLogMaxBytes
			}
			return value
		},
	}
	p.SearchPlaceholderLogMaxBytes.Init(base.mgr)

	p.EnableReduceStream = ParamItem{
		Key:          "proxy.reduceStream.enabled",
		FallbackKeys: []string{"proxy.queryView.enableReduceStream"},
		Version:      "3.1.0",
		DefaultValue: "true",
		Doc:          "Refreshable. Route supported new requests through Streaming Reduce. Streaming Search and Query stay on SearchOnViewStream/QueryOnViewStream without latency-weighted selection or hedging; batch requests (enabled=false) use adaptive replica selection and hedging.",
		Export:       true,
	}
	p.EnableReduceStream.Init(base.mgr)

	const defaultReduceStreamChunkBytes = "262144"
	p.ReduceStreamChunkBytes = ParamItem{
		Key:          "proxy.reduceStream.chunkBytes",
		FallbackKeys: []string{"proxy.queryView.reduceStreamChunkBytes"},
		Version:      "3.1.0",
		DefaultValue: defaultReduceStreamChunkBytes,
		Doc:          "Refreshable. Reducible-payload byte threshold captured once per request. Invalid or non-positive values use the default of 262144 bytes.",
		Export:       true,
		Formatter: func(value string) string {
			size, err := strconv.Atoi(value)
			if err != nil || size <= 0 {
				return defaultReduceStreamChunkBytes
			}
			return value
		},
	}
	p.ReduceStreamChunkBytes.Init(base.mgr)

	p.ReduceStreamPreAllocFactor = ParamItem{
		Key:          "proxy.reduceStream.preAllocFactor",
		Version:      "3.1.0",
		DefaultValue: "1",
		Doc:          "Fraction of the requested rows to reserve initially, rounded up. Use 0 for no initial reservation or 1 for the full page. Invalid values use 1.",
		Export:       true,
		Formatter: func(value string) string {
			factor, err := strconv.ParseFloat(value, 64)
			if err != nil || math.IsNaN(factor) || factor < 0 || factor > 1 {
				return "1"
			}
			return value
		},
	}
	p.ReduceStreamPreAllocFactor.Init(base.mgr)
}

// /////////////////////////////////////////////////////////////////////////////
// --- querycoord ---
type queryCoordConfig struct {
	// Deprecated: Since 2.2.0
	RetryNum ParamItem `refreshable:"true"`
	// Deprecated: Since 2.2.0
	RetryInterval ParamItem `refreshable:"true"`
	// Deprecated: Since 2.3.4
	TaskMergeCap ParamItem `refreshable:"false"`

	TaskExecutionCap ParamItem `refreshable:"true"`

	// ---- Handoff ---
	// Deprecated: Since 2.2.2
	AutoHandoff ParamItem `refreshable:"true"`

	// ---- Balance ---
	AutoBalance                         ParamItem `refreshable:"true"`
	AutoBalanceChannel                  ParamItem `refreshable:"true"`
	Balancer                            ParamItem `refreshable:"true"`
	BalanceTriggerOrder                 ParamItem `refreshable:"true"`
	GlobalRowCountFactor                ParamItem `refreshable:"true"`
	ScoreUnbalanceTolerationFactor      ParamItem `refreshable:"true"`
	ReverseUnbalanceTolerationFactor    ParamItem `refreshable:"true"`
	OverloadedMemoryThresholdPercentage ParamItem `refreshable:"true"`
	BalanceIntervalSeconds              ParamItem `refreshable:"true"`
	MemoryUsageMaxDifferencePercentage  ParamItem `refreshable:"true"`
	RowCountFactor                      ParamItem `refreshable:"true"`
	SegmentCountFactor                  ParamItem `refreshable:"true"`
	GlobalSegmentCountFactor            ParamItem `refreshable:"true"`
	CollectionChannelCountFactor        ParamItem `refreshable:"true"`
	SegmentCountMaxSteps                ParamItem `refreshable:"true"`
	RowCountMaxSteps                    ParamItem `refreshable:"true"`
	RandomMaxSteps                      ParamItem `refreshable:"true"`
	GrowingRowCountWeight               ParamItem `refreshable:"true"`
	DelegatorMemoryOverloadFactor       ParamItem `refreshable:"true"`
	BalanceCostThreshold                ParamItem `refreshable:"true"`

	SegmentCheckInterval       ParamItem `refreshable:"true"`
	ChannelCheckInterval       ParamItem `refreshable:"true"`
	BalanceCheckInterval       ParamItem `refreshable:"true"`
	AutoBalanceInterval        ParamItem `refreshable:"true"`
	IndexCheckInterval         ParamItem `refreshable:"true"`
	ChannelTaskTimeout         ParamItem `refreshable:"true"`
	SegmentTaskTimeout         ParamItem `refreshable:"true"`
	DistPullInterval           ParamItem `refreshable:"false"`
	DispatchInterval           ParamItem `refreshable:"false"`
	HeartbeatAvailableInterval ParamItem `refreshable:"true"`
	LoadTimeoutSeconds         ParamItem `refreshable:"true"`
	AutoReleaseEnabled         ParamItem `refreshable:"true"`
	AutoReleaseTTISeconds      ParamItem `refreshable:"true"`
	AutoReleaseCheckInterval   ParamItem `refreshable:"true"`
	AutoReleaseConcurrency     ParamItem `refreshable:"true"`

	AutoReleaseLRUHighWatermark ParamItem `refreshable:"true"`
	AutoReleaseLRULowWatermark  ParamItem `refreshable:"true"`
	AutoReleaseLRUMaxEvictions  ParamItem `refreshable:"true"`

	DistributionRequestTimeout  ParamItem `refreshable:"true"`
	HeartBeatWarningLag         ParamItem `refreshable:"true"`
	EnableDataDistributionDelta ParamItem `refreshable:"true"`

	// Deprecated: Since 2.2.2, QueryCoord do not use HandOff logic anymore
	CheckHandoffInterval ParamItem `refreshable:"true"`
	EnableActiveStandby  ParamItem `refreshable:"false"`

	// Deprecated: Since 2.2.2, use different interval for different checker
	CheckInterval ParamItem `refreshable:"true"`

	NextTargetSurviveTime          ParamItem `refreshable:"true"`
	UpdateNextTargetInterval       ParamItem `refreshable:"false"`
	CheckNodeInReplicaInterval     ParamItem `refreshable:"false"`
	CheckResourceGroupInterval     ParamItem `refreshable:"false"`
	LeaderViewUpdateInterval       ParamItem `refreshable:"false"`
	EnableRGAutoRecover            ParamItem `refreshable:"true"`
	CheckHealthInterval            ParamItem `refreshable:"false"`
	CheckHealthRPCTimeout          ParamItem `refreshable:"true"`
	BrokerTimeout                  ParamItem `refreshable:"false"`
	CollectionRecoverTimesLimit    ParamItem `refreshable:"true"`
	ObserverTaskParallel           ParamItem `refreshable:"false"`
	CheckAutoBalanceConfigInterval ParamItem `refreshable:"false"`
	CheckNodeSessionInterval       ParamItem `refreshable:"false"`
	GracefulStopTimeout            ParamItem `refreshable:"true"`
	EnableStoppingBalance          ParamItem `refreshable:"true"`
	StoppingBalanceAssignPolicy    ParamItem `refreshable:"true"`
	ChannelExclusiveNodeFactor     ParamItem `refreshable:"true"`

	CollectionObserverInterval                   ParamItem `refreshable:"false"`
	CollectionBalanceSegmentBatchSize            ParamItem `refreshable:"true"`
	CollectionBalanceChannelBatchSize            ParamItem `refreshable:"true"`
	UpdateCollectionLoadStatusInterval           ParamItem `refreshable:"false"`
	ClusterLevelLoadReplicaNumber                ParamItem `refreshable:"true"`
	ClusterLevelLoadResourceGroups               ParamItem `refreshable:"true"`
	ClusterLevelLoadForceOverrideUserReplicaMode ParamItem `refreshable:"true"`
	ClusterLevelLoadWaitRGReadyTimeout           ParamItem `refreshable:"true"`

	// balance batch size in one trigger
	BalanceSegmentBatchSize            ParamItem `refreshable:"true"`
	BalanceChannelBatchSize            ParamItem `refreshable:"true"`
	EnableBalanceOnMultipleCollections ParamItem `refreshable:"true"`

	// query node task parallelism factor
	QueryNodeTaskParallelismFactor ParamItem `refreshable:"true"`

	// channel task capacity fraction
	ChannelTaskCapFraction ParamItem `refreshable:"true"`

	BalanceCheckCollectionMaxCount    ParamItem `refreshable:"true"`
	ResourceExhaustionPenaltyDuration ParamItem `refreshable:"true"`
	ResourceExhaustionCleanupInterval ParamItem `refreshable:"true"`

	AutoscalePrecheckEnabled ParamItem `refreshable:"true"`
	AutoscaleEnabled         ParamItem `refreshable:"true"`
	AutoscaleMaxMemoryLimit  ParamItem `refreshable:"true"`
	AutoscaleMaxDiskLimit    ParamItem `refreshable:"true"`

	UpdateTargetNeedSegmentDataReady ParamItem `refreshable:"true"`

	AutoWarmupForNonPKIsolationCollection ParamItem `refreshable:"false"`
}

func autoReleaseWatermarkFormatter(defaultValue string) func(string) string {
	return func(v string) string {
		value, err := strconv.ParseFloat(v, 64)
		if err != nil || !(value > 0 && value <= 100) {
			mlog.Warn(context.TODO(), "collection LRU memory watermark must be in (0, 100], using default", mlog.String("configured", v))
			return defaultValue
		}
		return v
	}
}

func (p *queryCoordConfig) init(base *BaseTable) {
	// ---- Task ---
	p.RetryNum = ParamItem{
		Key:          "queryCoord.task.retrynum",
		Version:      "2.2.0",
		DefaultValue: "5",
	}
	p.RetryNum.Init(base.mgr)

	p.RetryInterval = ParamItem{
		Key:          "queryCoord.task.retryinterval",
		Version:      "2.2.0",
		DefaultValue: strconv.FormatInt(int64(10*time.Second), 10),
	}
	p.RetryInterval.Init(base.mgr)

	p.TaskMergeCap = ParamItem{
		Key:          "queryCoord.taskMergeCap",
		Version:      "2.2.0",
		DefaultValue: "1",
		Export:       true,
	}
	p.TaskMergeCap.Init(base.mgr)

	p.TaskExecutionCap = ParamItem{
		Key:          "queryCoord.taskExecutionCap",
		Version:      "2.2.0",
		DefaultValue: "360",
		Export:       true,
	}
	p.TaskExecutionCap.Init(base.mgr)

	p.AutoHandoff = ParamItem{
		Key:          "queryCoord.autoHandoff",
		Version:      "2.0.0",
		DefaultValue: "true",
		PanicIfEmpty: true,
		Doc: `Switch value to control if to automatically replace a growing segment with the corresponding indexed sealed segment when the growing segment reaches the sealing threshold.
If this parameter is set false, Milvus simply searches the growing segments with brute force.`,
		Export: true,
	}
	p.AutoHandoff.Init(base.mgr)

	p.AutoBalance = ParamItem{
		Key:          "queryCoord.autoBalance",
		Version:      "2.0.0",
		DefaultValue: "true",
		PanicIfEmpty: true,
		Doc:          "Switch value to control if to automatically balance the memory usage among query nodes by distributing segment loading and releasing operations evenly.",
		Export:       true,
	}
	p.AutoBalance.Init(base.mgr)

	p.AutoBalanceChannel = ParamItem{
		Key:          "queryCoord.autoBalanceChannel",
		Version:      "2.3.4",
		DefaultValue: "true",
		PanicIfEmpty: true,
		Doc:          "Enable auto balance channel",
		Export:       true,
	}
	p.AutoBalanceChannel.Init(base.mgr)

	p.Balancer = ParamItem{
		Key:          "queryCoord.balancer",
		Version:      "2.0.0",
		DefaultValue: "ChannelLevelScoreBalancer",
		PanicIfEmpty: false,
		Doc:          "auto balancer used for segments on queryNodes",
		Export:       true,
	}
	p.Balancer.Init(base.mgr)

	p.BalanceTriggerOrder = ParamItem{
		Key:          "queryCoord.balanceTriggerOrder",
		Version:      "2.5.8",
		DefaultValue: "ByRowCount",
		PanicIfEmpty: false,
		Doc:          "sorting order for collection balancing, options: ByRowCount, ByCollectionID",
		Export:       false,
	}
	p.BalanceTriggerOrder.Init(base.mgr)

	p.GlobalRowCountFactor = ParamItem{
		Key:          "queryCoord.globalRowCountFactor",
		Version:      "2.0.0",
		DefaultValue: "0.1",
		PanicIfEmpty: true,
		Doc:          "the weight used when balancing segments among queryNodes",
		Export:       true,
	}
	p.GlobalRowCountFactor.Init(base.mgr)

	p.RowCountFactor = ParamItem{
		Key:          "queryCoord.rowCountFactor",
		Version:      "2.3.0",
		DefaultValue: "0.4",
		PanicIfEmpty: true,
		Doc:          "the row count weight used when balancing segments among queryNodes",
		Export:       true,
	}
	p.RowCountFactor.Init(base.mgr)

	p.SegmentCountFactor = ParamItem{
		Key:          "queryCoord.segmentCountFactor",
		Version:      "2.3.0",
		DefaultValue: "0.4",
		PanicIfEmpty: true,
		Doc:          "the segment count weight used when balancing segments among queryNodes",
		Export:       true,
	}
	p.SegmentCountFactor.Init(base.mgr)

	p.GlobalSegmentCountFactor = ParamItem{
		Key:          "queryCoord.globalSegmentCountFactor",
		Version:      "2.3.0",
		DefaultValue: "0.1",
		PanicIfEmpty: true,
		Doc:          "the segment count weight used when balancing segments among queryNodes",
		Export:       true,
	}
	p.GlobalSegmentCountFactor.Init(base.mgr)

	p.CollectionChannelCountFactor = ParamItem{
		Key:          "queryCoord.collectionChannelCountFactor",
		Version:      "2.4.18",
		DefaultValue: "10",
		PanicIfEmpty: true,
		Doc: `the channel count weight used when balancing channels among queryNodes,
		A higher value reduces the likelihood of assigning channels from the same collection to the same QueryNode. Set to 1 to disable this feature.`,
		Export: true,
	}
	p.CollectionChannelCountFactor.Init(base.mgr)

	p.SegmentCountMaxSteps = ParamItem{
		Key:          "queryCoord.segmentCountMaxSteps",
		Version:      "2.3.0",
		DefaultValue: "50",
		PanicIfEmpty: true,
		Doc:          "segment count based plan generator max steps",
		Export:       true,
	}
	p.SegmentCountMaxSteps.Init(base.mgr)

	p.RowCountMaxSteps = ParamItem{
		Key:          "queryCoord.rowCountMaxSteps",
		Version:      "2.3.0",
		DefaultValue: "50",
		PanicIfEmpty: true,
		Doc:          "segment count based plan generator max steps",
		Export:       true,
	}
	p.RowCountMaxSteps.Init(base.mgr)

	p.RandomMaxSteps = ParamItem{
		Key:          "queryCoord.randomMaxSteps",
		Version:      "2.3.0",
		DefaultValue: "10",
		PanicIfEmpty: true,
		Doc:          "segment count based plan generator max steps",
		Export:       true,
	}
	p.RandomMaxSteps.Init(base.mgr)

	p.ScoreUnbalanceTolerationFactor = ParamItem{
		Key:          "queryCoord.scoreUnbalanceTolerationFactor",
		Version:      "2.0.0",
		DefaultValue: "0.05",
		PanicIfEmpty: true,
		Doc:          "the least value for unbalanced extent between from and to nodes when doing balance",
		Export:       true,
	}
	p.ScoreUnbalanceTolerationFactor.Init(base.mgr)

	p.ReverseUnbalanceTolerationFactor = ParamItem{
		Key:          "queryCoord.reverseUnBalanceTolerationFactor",
		Version:      "2.0.0",
		DefaultValue: "1.3",
		PanicIfEmpty: true,
		Doc:          "the largest value for unbalanced extent between from and to nodes after doing balance",
		Export:       true,
	}
	p.ReverseUnbalanceTolerationFactor.Init(base.mgr)

	p.OverloadedMemoryThresholdPercentage = ParamItem{
		Key:          "queryCoord.overloadedMemoryThresholdPercentage",
		Version:      "2.0.0",
		DefaultValue: "90",
		PanicIfEmpty: true,
		Doc:          "The threshold of memory usage (in percentage) in a query node to trigger the sealed segment balancing.",
		Export:       true,
	}
	p.OverloadedMemoryThresholdPercentage.Init(base.mgr)

	p.BalanceIntervalSeconds = ParamItem{
		Key:          "queryCoord.balanceIntervalSeconds",
		Version:      "2.0.0",
		DefaultValue: "60",
		PanicIfEmpty: true,
		Doc:          "The interval at which query coord balances the memory usage among query nodes.",
		Export:       true,
	}
	p.BalanceIntervalSeconds.Init(base.mgr)

	p.GrowingRowCountWeight = ParamItem{
		Key:          "queryCoord.growingRowCountWeight",
		Version:      "2.3.5",
		DefaultValue: "4.0",
		PanicIfEmpty: true,
		Doc:          "the memory weight of growing segment row count",
		Export:       true,
	}
	p.GrowingRowCountWeight.Init(base.mgr)

	p.DelegatorMemoryOverloadFactor = ParamItem{
		Key:          "queryCoord.delegatorMemoryOverloadFactor",
		Version:      "2.3.19",
		DefaultValue: "0.1",
		PanicIfEmpty: true,
		Doc:          "the factor of delegator overloaded memory",
		Export:       true,
	}
	p.DelegatorMemoryOverloadFactor.Init(base.mgr)

	p.BalanceCostThreshold = ParamItem{
		Key:          "queryCoord.balanceCostThreshold",
		Version:      "2.4.0",
		DefaultValue: "0.001",
		PanicIfEmpty: true,
		Doc:          "the threshold of balance cost, if the difference of cluster's cost after executing the balance plan is less than this value, the plan will not be executed",
		Export:       true,
	}
	p.BalanceCostThreshold.Init(base.mgr)

	p.MemoryUsageMaxDifferencePercentage = ParamItem{
		Key:          "queryCoord.memoryUsageMaxDifferencePercentage",
		Version:      "2.0.0",
		DefaultValue: "30",
		PanicIfEmpty: true,
		Doc:          "The threshold of memory usage difference (in percentage) between any two query nodes to trigger the sealed segment balancing.",
		Export:       true,
	}
	p.MemoryUsageMaxDifferencePercentage.Init(base.mgr)

	p.CheckInterval = ParamItem{
		Key:          "queryCoord.checkInterval",
		Version:      "2.0.0",
		DefaultValue: "10000",
		PanicIfEmpty: true,
		Export:       true,
	}
	p.CheckInterval.Init(base.mgr)

	p.SegmentCheckInterval = ParamItem{
		Key:          "queryCoord.checkSegmentInterval",
		Version:      "2.3.0",
		DefaultValue: "3000",
		PanicIfEmpty: true,
		Export:       true,
	}
	p.SegmentCheckInterval.Init(base.mgr)

	p.ChannelCheckInterval = ParamItem{
		Key:          "queryCoord.checkChannelInterval",
		Version:      "2.3.0",
		DefaultValue: "3000",
		PanicIfEmpty: true,
		Export:       true,
	}
	p.ChannelCheckInterval.Init(base.mgr)

	p.BalanceCheckInterval = ParamItem{
		Key:          "queryCoord.checkBalanceInterval",
		Version:      "2.3.0",
		DefaultValue: "300",
		PanicIfEmpty: true,
		Export:       true,
	}
	p.BalanceCheckInterval.Init(base.mgr)

	p.IndexCheckInterval = ParamItem{
		Key:          "queryCoord.checkIndexInterval",
		Version:      "2.3.0",
		DefaultValue: "10000",
		PanicIfEmpty: true,
		Export:       true,
	}
	p.IndexCheckInterval.Init(base.mgr)

	p.ChannelTaskTimeout = ParamItem{
		Key:          "queryCoord.channelTaskTimeout",
		Version:      "2.0.0",
		DefaultValue: "120000",
		PanicIfEmpty: true,
		Doc:          "2 minutes",
		Export:       true,
	}
	p.ChannelTaskTimeout.Init(base.mgr)

	p.SegmentTaskTimeout = ParamItem{
		Key:          "queryCoord.segmentTaskTimeout",
		Version:      "2.0.0",
		DefaultValue: "300000",
		PanicIfEmpty: true,
		Doc:          "5 minutes",
		Export:       true,
	}
	p.SegmentTaskTimeout.Init(base.mgr)

	p.DistPullInterval = ParamItem{
		Key:          "queryCoord.distPullInterval",
		Version:      "2.0.0",
		DefaultValue: "500",
		PanicIfEmpty: true,
		Export:       true,
	}
	p.DistPullInterval.Init(base.mgr)

	p.DispatchInterval = ParamItem{
		Key:          "queryCoord.dispatchInterval",
		Version:      "2.6.0",
		DefaultValue: "500",
		PanicIfEmpty: true,
		Export:       true,
	}
	p.DispatchInterval.Init(base.mgr)

	p.LoadTimeoutSeconds = ParamItem{
		Key:          "queryCoord.loadTimeoutSeconds",
		Version:      "2.0.0",
		DefaultValue: "600",
		PanicIfEmpty: true,
		Export:       true,
	}
	p.LoadTimeoutSeconds.Init(base.mgr)

	p.AutoReleaseEnabled = ParamItem{
		Key:          "queryCoord.autoRelease.enabled",
		Version:      "3.0.0",
		DefaultValue: "false",
		Doc:          "whether QueryCoord releases collections after the configured time to idle (TTI) or under Worker QN memory pressure; effective only when proxy.enableAutoLoad is true",
		Export:       true,
	}
	p.AutoReleaseEnabled.Init(base.mgr)

	p.AutoReleaseTTISeconds = ParamItem{
		Key:          "queryCoord.autoRelease.ttiSeconds",
		Version:      "3.0.0",
		DefaultValue: "3600",
		PanicIfEmpty: true,
		Export:       true,
		Formatter: func(v string) string {
			seconds, err := strconv.ParseInt(v, 10, 64)
			if err != nil || seconds <= 0 || seconds > math.MaxInt64/int64(time.Second) {
				mlog.Warn(context.TODO(), "queryCoord.autoRelease.ttiSeconds must be positive and fit time.Duration, using default",
					mlog.String("configured", v))
				return p.AutoReleaseTTISeconds.DefaultValue
			}
			return v
		},
	}
	p.AutoReleaseTTISeconds.Init(base.mgr)

	p.AutoReleaseCheckInterval = ParamItem{
		Key:          "queryCoord.autoRelease.checkIntervalSeconds",
		Version:      "3.0.0",
		DefaultValue: "10",
		PanicIfEmpty: true,
		Export:       true,
		Formatter: func(v string) string {
			seconds, err := strconv.ParseInt(v, 10, 64)
			if err != nil || seconds <= 0 || seconds > math.MaxInt64/int64(time.Second) {
				mlog.Warn(context.TODO(), "queryCoord.autoRelease.checkIntervalSeconds must be positive and fit time.Duration, using default",
					mlog.String("configured", v))
				return p.AutoReleaseCheckInterval.DefaultValue
			}
			return v
		},
	}
	p.AutoReleaseCheckInterval.Init(base.mgr)

	p.AutoReleaseConcurrency = ParamItem{
		Key:          "queryCoord.autoRelease.releaseConcurrency",
		Version:      "3.0.0",
		DefaultValue: "16",
		PanicIfEmpty: true,
		Doc:          "maximum concurrent automatic collection releases",
		Export:       true,
		Formatter: func(v string) string {
			if getAsInt(v) <= 0 {
				mlog.Warn(context.TODO(), "queryCoord.autoRelease.releaseConcurrency must be positive, using default",
					mlog.String("configured", v))
				return p.AutoReleaseConcurrency.DefaultValue
			}
			return v
		},
	}
	p.AutoReleaseConcurrency.Init(base.mgr)

	p.AutoReleaseLRUHighWatermark = ParamItem{
		Key:          "queryCoord.autoRelease.lruHighWatermarkPercentage",
		Version:      "3.0.0",
		DefaultValue: "85",
		Export:       true,
		Doc:          "Worker QueryNode pool anonymous resident memory percentage that starts collection LRU release; takes effect on the next scan",
		Formatter:    autoReleaseWatermarkFormatter("85"),
	}
	p.AutoReleaseLRUHighWatermark.Init(base.mgr)
	p.AutoReleaseLRULowWatermark = ParamItem{
		Key:          "queryCoord.autoRelease.lruLowWatermarkPercentage",
		Version:      "3.0.0",
		DefaultValue: "80",
		Export:       true,
		Doc:          "Worker QueryNode pool anonymous resident memory percentage that stops selecting collection LRU releases; must be below the high watermark",
		Formatter:    autoReleaseWatermarkFormatter("80"),
	}
	p.AutoReleaseLRULowWatermark.Init(base.mgr)
	p.AutoReleaseLRUMaxEvictions = ParamItem{
		Key:          "queryCoord.autoRelease.lruMaxEvictionsPerScan",
		Version:      "3.0.0",
		DefaultValue: "64",
		Export:       true,
		Doc:          "maximum queued and running collection LRU releases across scans",
		Formatter: func(v string) string {
			value, err := strconv.Atoi(v)
			if err != nil || value <= 0 {
				mlog.Warn(context.TODO(), "queryCoord.autoRelease.lruMaxEvictionsPerScan must be positive, using default", mlog.String("configured", v))
				return "64"
			}
			return v
		},
	}
	p.AutoReleaseLRUMaxEvictions.Init(base.mgr)

	p.HeartbeatAvailableInterval = ParamItem{
		Key:          "queryCoord.heartbeatAvailableInterval",
		Version:      "2.2.1",
		DefaultValue: "10000",
		PanicIfEmpty: true,
		Doc:          "10s, Only QueryNodes which fetched heartbeats within the duration are available",
		Export:       true,
	}
	p.HeartbeatAvailableInterval.Init(base.mgr)

	p.CheckHandoffInterval = ParamItem{
		Key:          "queryCoord.checkHandoffInterval",
		DefaultValue: "5000",
		Version:      "2.2.0",
		PanicIfEmpty: true,
		Export:       true,
	}
	p.CheckHandoffInterval.Init(base.mgr)

	p.EnableActiveStandby = ParamItem{
		Key:          "queryCoord.enableActiveStandby",
		Version:      "2.2.0",
		DefaultValue: "false",
		Export:       true,
	}
	p.EnableActiveStandby.Init(base.mgr)

	p.NextTargetSurviveTime = ParamItem{
		Key:          "queryCoord.NextTargetSurviveTime",
		Version:      "2.0.0",
		DefaultValue: "300",
		PanicIfEmpty: true,
	}
	p.NextTargetSurviveTime.Init(base.mgr)

	p.UpdateNextTargetInterval = ParamItem{
		Key:          "queryCoord.UpdateNextTargetInterval",
		Version:      "2.0.0",
		DefaultValue: "10",
		PanicIfEmpty: true,
	}
	p.UpdateNextTargetInterval.Init(base.mgr)

	p.CheckNodeInReplicaInterval = ParamItem{
		Key:          "queryCoord.checkNodeInReplicaInterval",
		Version:      "2.2.3",
		DefaultValue: "60",
		PanicIfEmpty: true,
	}
	p.CheckNodeInReplicaInterval.Init(base.mgr)

	p.CheckResourceGroupInterval = ParamItem{
		Key:          "queryCoord.checkResourceGroupInterval",
		Version:      "2.2.3",
		DefaultValue: "10",
		PanicIfEmpty: true,
	}
	p.CheckResourceGroupInterval.Init(base.mgr)

	p.LeaderViewUpdateInterval = ParamItem{
		Key:          "queryCoord.leaderViewUpdateInterval",
		Doc:          "the interval duration(in seconds) for LeaderObserver to fetch LeaderView from querynodes",
		Version:      "2.3.4",
		DefaultValue: "1",
		PanicIfEmpty: true,
	}
	p.LeaderViewUpdateInterval.Init(base.mgr)

	p.EnableRGAutoRecover = ParamItem{
		Key:          "queryCoord.enableRGAutoRecover",
		Version:      "2.2.3",
		DefaultValue: "true",
		PanicIfEmpty: true,
	}
	p.EnableRGAutoRecover.Init(base.mgr)

	p.CheckHealthInterval = ParamItem{
		Key:          "queryCoord.checkHealthInterval",
		Version:      "2.2.7",
		DefaultValue: "3000",
		PanicIfEmpty: true,
		Doc:          "3s, the interval when query coord try to check health of query node",
		Export:       true,
	}
	p.CheckHealthInterval.Init(base.mgr)

	p.UpdateCollectionLoadStatusInterval = ParamItem{
		Key:          "queryCoord.updateCollectionLoadStatusInterval",
		Version:      "2.4.7",
		DefaultValue: "5",
		PanicIfEmpty: true,
		Doc:          "5m, max interval of updating collection loaded status for check health",
		Export:       true,
	}

	p.UpdateCollectionLoadStatusInterval.Init(base.mgr)

	p.CheckHealthRPCTimeout = ParamItem{
		Key:          "queryCoord.checkHealthRPCTimeout",
		Version:      "2.2.7",
		DefaultValue: "2000",
		PanicIfEmpty: true,
		Doc:          "100ms, the timeout of check health rpc to query node",
		Export:       true,
	}
	p.CheckHealthRPCTimeout.Init(base.mgr)

	p.BrokerTimeout = ParamItem{
		Key:          "queryCoord.brokerTimeout",
		Version:      "2.3.0",
		DefaultValue: "5000",
		PanicIfEmpty: true,
		Doc:          "5000ms, querycoord broker rpc timeout",
		Export:       true,
	}
	p.BrokerTimeout.Init(base.mgr)

	p.CollectionRecoverTimesLimit = ParamItem{
		Key:          "queryCoord.collectionRecoverTimes",
		Version:      "2.3.3",
		DefaultValue: "3",
		PanicIfEmpty: true,
		Doc:          "if collection recover times reach the limit during loading state, release it",
		Export:       true,
	}
	p.CollectionRecoverTimesLimit.Init(base.mgr)

	p.ObserverTaskParallel = ParamItem{
		Key:          "queryCoord.observerTaskParallel",
		Version:      "2.3.2",
		DefaultValue: "16",
		PanicIfEmpty: true,
		Doc:          "the parallel observer dispatcher task number",
		Export:       true,
	}
	p.ObserverTaskParallel.Init(base.mgr)

	p.CheckAutoBalanceConfigInterval = ParamItem{
		Key:          "queryCoord.checkAutoBalanceConfigInterval",
		Version:      "2.3.3",
		DefaultValue: "10",
		PanicIfEmpty: true,
		Doc:          "the interval of check auto balance config",
		Export:       true,
	}
	p.CheckAutoBalanceConfigInterval.Init(base.mgr)

	p.CheckNodeSessionInterval = ParamItem{
		Key:          "queryCoord.checkNodeSessionInterval",
		Version:      "2.3.4",
		DefaultValue: "60",
		PanicIfEmpty: true,
		Doc:          "the interval(in seconds) of check querynode cluster session",
		Export:       true,
	}
	p.CheckNodeSessionInterval.Init(base.mgr)

	p.DistributionRequestTimeout = ParamItem{
		Key:          "queryCoord.distRequestTimeout",
		Version:      "2.3.6",
		DefaultValue: "5000",
		Doc:          "the request timeout for querycoord fetching data distribution from querynodes, in milliseconds",
		Export:       true,
	}
	p.DistributionRequestTimeout.Init(base.mgr)

	p.HeartBeatWarningLag = ParamItem{
		Key:          "queryCoord.heatbeatWarningLag",
		Version:      "2.3.6",
		DefaultValue: "5000",
		Doc:          "the lag value for querycoord report warning when last heatbeat is too old, in milliseconds",
		Export:       true,
	}
	p.HeartBeatWarningLag.Init(base.mgr)

	p.EnableDataDistributionDelta = ParamItem{
		Key:          "queryCoord.enableDataDistributionDelta",
		Version:      "2.6.19",
		DefaultValue: "true",
		Doc:          "whether querycoord requests delta data distribution reports from querynodes",
		Export:       true,
	}
	p.EnableDataDistributionDelta.Init(base.mgr)

	p.GracefulStopTimeout = ParamItem{
		Key:          "queryCoord.gracefulStopTimeout",
		Version:      "2.3.7",
		DefaultValue: strconv.Itoa(DefaultCoordGracefulStopTimeout),
		Doc:          "seconds. force stop node without graceful stop",
		Export:       true,
	}
	p.GracefulStopTimeout.Init(base.mgr)

	p.EnableStoppingBalance = ParamItem{
		Key:          "queryCoord.enableStoppingBalance",
		Version:      "2.3.13",
		DefaultValue: "true",
		Doc:          "whether enable stopping balance",
		Export:       true,
	}
	p.EnableStoppingBalance.Init(base.mgr)

	p.StoppingBalanceAssignPolicy = ParamItem{
		Key:          "queryCoord.stoppingBalanceAssignPolicy",
		Version:      "2.6.7",
		DefaultValue: "ScoreBased",
		Doc:          "assign policy for stopping balance, options: RoundRobin, RowCount, ScoreBased",
		Export:       true,
	}
	p.StoppingBalanceAssignPolicy.Init(base.mgr)

	p.ChannelExclusiveNodeFactor = ParamItem{
		Key:          "queryCoord.channelExclusiveNodeFactor",
		Version:      "2.4.2",
		DefaultValue: "3",
		Doc:          "minimum RW QueryNode count per channel required to enable channel exclusive mode",
		Export:       true,
	}
	p.ChannelExclusiveNodeFactor.Init(base.mgr)

	p.CollectionObserverInterval = ParamItem{
		Key:          "queryCoord.collectionObserverInterval",
		Version:      "2.4.4",
		DefaultValue: "200",
		Doc:          "the interval of collection observer",
		Export:       true,
	}
	p.CollectionObserverInterval.Init(base.mgr)

	p.CollectionBalanceSegmentBatchSize = ParamItem{
		Key:          "queryCoord.collectionBalanceSegmentBatchSize",
		Version:      "2.4.7",
		DefaultValue: "5",
		Doc:          "the max balance task number for collection at each round",
		Export:       false,
	}
	p.CollectionBalanceSegmentBatchSize.Init(base.mgr)

	p.CollectionBalanceChannelBatchSize = ParamItem{
		Key:          "queryCoord.collectionBalanceChannelBatchSize",
		Version:      "2.4.18",
		DefaultValue: "1",
		Doc:          "the max balance task number for channel at each round",
		Export:       false,
	}
	p.CollectionBalanceChannelBatchSize.Init(base.mgr)

	p.ClusterLevelLoadReplicaNumber = ParamItem{
		Key:          "queryCoord.clusterLevelLoadReplicaNumber",
		Version:      "2.4.7",
		DefaultValue: "0",
		Doc:          "the cluster level default value for load replica number",
		Export:       false,
	}
	p.ClusterLevelLoadReplicaNumber.Init(base.mgr)

	p.ClusterLevelLoadResourceGroups = ParamItem{
		Key:          "queryCoord.clusterLevelLoadResourceGroups",
		Version:      "2.4.7",
		DefaultValue: "",
		Doc:          "resource group names for load collection should be at least equal to queryCoord.clusterLevelLoadReplicaNumber, separate with commas",
		Export:       false,
	}
	p.ClusterLevelLoadResourceGroups.Init(base.mgr)

	p.ClusterLevelLoadForceOverrideUserReplicaMode = ParamItem{
		Key:          "queryCoord.clusterLevelLoadForceOverrideUserReplicaMode",
		Version:      "2.6.14",
		DefaultValue: "false",
		Doc:          "when true and cluster-level load replica/RG config is complete, new load requests use the cluster-level load config even if users specify replica number or resource groups. Existing user-specified collections are taken over when they need a load-config update; collections already matching the cluster-level config may not be rewritten immediately, so their user-specified marker can remain until a later update. This is a one-way takeover: once a collection is updated, it is converted to cluster-level managed mode and turning this back off will not restore the previous user-specified replica mode.",
		Export:       false,
	}
	p.ClusterLevelLoadForceOverrideUserReplicaMode.Init(base.mgr)

	p.ClusterLevelLoadWaitRGReadyTimeout = ParamItem{
		Key:          "queryCoord.clusterLevelLoadWaitRGReadyTimeout",
		Version:      "2.6.13",
		DefaultValue: "3m",
		Doc:          "timeout for waiting resource group to have all requested nodes before assigning nodes to new replicas during cluster-level load config scale-up. 0 means no waiting.",
		Export:       false,
	}
	p.ClusterLevelLoadWaitRGReadyTimeout.Init(base.mgr)

	p.AutoBalanceInterval = ParamItem{
		Key:          "queryCoord.autoBalanceInterval",
		Version:      "2.5.3",
		DefaultValue: "3000",
		Doc:          "the interval for triggerauto balance",
		PanicIfEmpty: true,
		Export:       true,
	}
	p.AutoBalanceInterval.Init(base.mgr)

	p.BalanceSegmentBatchSize = ParamItem{
		Key:          "queryCoord.balanceSegmentBatchSize",
		FallbackKeys: []string{"queryCoord.collectionBalanceSegmentBatchSize"},
		Version:      "2.5.14",
		DefaultValue: "5",
		Doc:          "the max balance task number for segment at each round, which is used for queryCoord to trigger balance on multiple collections",
		Export:       false,
	}
	p.BalanceSegmentBatchSize.Init(base.mgr)

	p.BalanceChannelBatchSize = ParamItem{
		Key:          "queryCoord.balanceChannelBatchSize",
		FallbackKeys: []string{"queryCoord.collectionBalanceChannelBatchSize"},
		Version:      "2.5.14",
		DefaultValue: "1",
		Doc:          "the max balance task number for channel at each round, which is used for queryCoord to trigger balance on multiple collections",
		Export:       false,
	}
	p.BalanceChannelBatchSize.Init(base.mgr)

	p.EnableBalanceOnMultipleCollections = ParamItem{
		Key:          "queryCoord.enableBalanceOnMultipleCollections",
		Version:      "2.5.14",
		DefaultValue: "true",
		Doc:          "whether enable trigger balance on multiple collections at one time",
		Export:       false,
	}
	p.EnableBalanceOnMultipleCollections.Init(base.mgr)

	p.QueryNodeTaskParallelismFactor = ParamItem{
		Key:          "queryCoord.queryNodeTaskParallelismFactor",
		Version:      "2.5.14",
		DefaultValue: "20",
		Doc:          "the parallelism factor for query node task, which permit query node execute cpuNum * parallelismFactor tasks in parallel",
		Export:       false,
	}
	p.QueryNodeTaskParallelismFactor.Init(base.mgr)

	p.ChannelTaskCapFraction = ParamItem{
		Key:          "queryCoord.channelTaskCapFraction",
		Version:      "2.6.7",
		DefaultValue: "0.3",
		Doc:          "fraction of total task execution capacity reserved for channel tasks per node (0.0-1.0)",
		Export:       true,
	}
	p.ChannelTaskCapFraction.Init(base.mgr)

	p.BalanceCheckCollectionMaxCount = ParamItem{
		Key:          "queryCoord.balanceCheckCollectionMaxCount",
		Version:      "2.6.2",
		DefaultValue: "100",
		Doc:          "the max collection count for each balance check",
		Export:       false,
	}
	p.BalanceCheckCollectionMaxCount.Init(base.mgr)
	p.ResourceExhaustionPenaltyDuration = ParamItem{
		Key:          "queryCoord.resourceExhaustionPenaltyDuration",
		Version:      "2.6.7",
		DefaultValue: "30",
		Doc: `Duration (in seconds) that a query node remains marked as resource exhausted after reaching resource limits.
During this period, the node won't receive new tasks to loading resource.
Set to 0 to disable the penalty period.`,
		Export: true,
	}
	p.ResourceExhaustionPenaltyDuration.Init(base.mgr)

	p.ResourceExhaustionCleanupInterval = ParamItem{
		Key:          "queryCoord.resourceExhaustionCleanupInterval",
		Version:      "2.6.7",
		DefaultValue: "10",
		Doc:          "Interval (in seconds) for cleaning up expired resource exhaustion marks on query nodes.",
		Export:       true,
	}
	p.ResourceExhaustionCleanupInterval.Init(base.mgr)

	p.AutoscalePrecheckEnabled = ParamItem{
		Key:          "queryCoord.autoscale.precheckEnabled",
		Version:      "3.0.0",
		DefaultValue: "false",
		Doc:          "Whether QueryCoord performs load resource precheck before committing load configuration changes and publishes demand counters after successful broadcasts. With tiered eviction enabled, only demand estimation is performed; capacity checks are skipped.",
		Export:       true,
	}
	p.AutoscalePrecheckEnabled.Init(base.mgr)

	p.AutoscaleEnabled = ParamItem{
		Key:          "queryCoord.autoscale.enabled",
		Version:      "3.0.0",
		DefaultValue: "false",
		Doc:          "Whether QueryCoord load resource precheck can use autoscale upper bounds to admit a load request when current QueryNode capacity is insufficient. This is effective only when precheckEnabled is true and tiered eviction is disabled.",
		Export:       true,
	}
	p.AutoscaleEnabled.Init(base.mgr)

	p.AutoscaleMaxMemoryLimit = ParamItem{
		Key:          "queryCoord.autoscale.maxMemoryLimit",
		Version:      "3.0.0",
		DefaultValue: "0",
		Doc:          "Maximum global QueryNode memory capacity after autoscale, unit: GiB (1 GiB = 1024^3 bytes). 0 means autoscale cannot add memory capacity.",
		Export:       true,
	}
	p.AutoscaleMaxMemoryLimit.Init(base.mgr)

	p.AutoscaleMaxDiskLimit = ParamItem{
		Key:          "queryCoord.autoscale.maxDiskLimit",
		Version:      "3.0.0",
		DefaultValue: "0",
		Doc:          "Maximum sum of Worker QueryNode LOCAL_STORAGE_SIZE after autoscale, unit: GiB (1 GiB = 1024^3 bytes). 0 means autoscale cannot add disk capacity.",
		Export:       true,
	}
	p.AutoscaleMaxDiskLimit.Init(base.mgr)

	p.UpdateTargetNeedSegmentDataReady = ParamItem{
		Key:          "queryCoord.updateTargetNeedSegmentDataReady",
		Version:      "2.6.8",
		DefaultValue: "true",
		Doc:          "update target need segment data ready",
		Export:       false,
	}
	p.UpdateTargetNeedSegmentDataReady.Init(base.mgr)

	p.AutoWarmupForNonPKIsolationCollection = ParamItem{
		Key:          "queryCoord.autoWarmupForNonPKIsolationCollection",
		Version:      "2.6.12",
		DefaultValue: "false",
		Doc:          `When enabled, forces vectorIndex, scalarField, and scalarIndex warmup to sync for collections without partition key isolation. vectorField is not affected.`,
		Forbidden:    true,
		Export:       false,
	}
	p.AutoWarmupForNonPKIsolationCollection.Init(base.mgr)
}

// /////////////////////////////////////////////////////////////////////////////
// --- querynode ---
type queryNodeConfig struct {
	skipDiskCapacityProbe bool

	MaterializeCodec           ParamItem `refreshable:"true"`
	MaterializeZstdMinBodySize ParamItem `refreshable:"true"`

	QueryViewTransformLogDrainConcurrency ParamItem `refreshable:"true"`
	StrictGroupStrategy                   ParamItem `refreshable:"true"`
	StrictGroupPhase1CandidateWeight      ParamItem `refreshable:"true"`
	StrictGroupSkipRefine                 ParamItem `refreshable:"true"`
	SoPath                                ParamItem `refreshable:"false"`

	// stats
	// Deprecated: Never used
	StatsPublishInterval ParamItem `refreshable:"true"`

	// segcore
	KnowhereFetchThreadPoolMaxSize     ParamItem `refreshable:"true"`
	KnowhereFetchThreadPoolSize        ParamItem `refreshable:"true"`
	KnowhereThreadPoolSize             ParamItem `refreshable:"true"`
	ChunkRows                          ParamItem `refreshable:"false"`
	FmindexCostRatio                   ParamItem `refreshable:"false"`
	EnableInterminSegmentIndex         ParamItem `refreshable:"false"`
	InterimIndexNlist                  ParamItem `refreshable:"false"`
	InterimIndexNProbe                 ParamItem `refreshable:"false"`
	InterimIndexSubDim                 ParamItem `refreshable:"false"`
	InterimIndexRefineRatio            ParamItem `refreshable:"false"`
	InterimIndexBuildRatio             ParamItem `refreshable:"false"`
	InterimIndexAsyncBuild             ParamItem `refreshable:"true"`
	InterimIndexAsyncFinalizeBudgetMs  ParamItem `refreshable:"true"`
	InterimIndexAsyncCatchupDeadlineMs ParamItem `refreshable:"true"`
	InterimIndexRefineQuantType        ParamItem `refreshable:"false"`
	InterimIndexRefineWithQuant        ParamItem `refreshable:"false"`
	DenseVectorInterminIndexType       ParamItem `refreshable:"false"`
	InterimIndexSparseIPAlgo           ParamItem `refreshable:"false"`
	InterimIndexSparseBM25Algo         ParamItem `refreshable:"false"`
	InterimIndexMemExpandRate          ParamItem `refreshable:"false"`
	InterimIndexBuildParallelRate      ParamItem `refreshable:"false"`
	InterimIndexGrowingBuildThreadRate ParamItem `refreshable:"true"`
	InterimIndexTargetIndexVersion     ParamItem `refreshable:"false"`
	MultipleChunkedEnable              ParamItem `refreshable:"false"` // Deprecated
	EnableGeometryCache                ParamItem `refreshable:"false"`
	EnableGISSplitFusion               ParamItem `refreshable:"false"`

	TieredWarmupScalarField         ParamItem `refreshable:"true"`
	TieredWarmupScalarIndex         ParamItem `refreshable:"true"`
	TieredWarmupVectorField         ParamItem `refreshable:"true"`
	TieredWarmupVectorIndex         ParamItem `refreshable:"true"`
	TieredMemoryLowWatermarkRatio   ParamItem `refreshable:"false"`
	TieredMemoryHighWatermarkRatio  ParamItem `refreshable:"false"`
	TieredDiskLowWatermarkRatio     ParamItem `refreshable:"false"`
	TieredDiskHighWatermarkRatio    ParamItem `refreshable:"false"`
	TieredEvictionEnabled           ParamItem `refreshable:"false"`
	TieredEvictableMemoryCacheRatio ParamItem `refreshable:"false"`
	TieredEvictableDiskCacheRatio   ParamItem `refreshable:"false"`
	TieredCacheTouchWindowMs        ParamItem `refreshable:"false"`
	TieredBackgroundEvictionEnabled ParamItem `refreshable:"false"`
	TieredEvictionIntervalMs        ParamItem `refreshable:"false"`
	CacheCellUnaccessedSurvivalTime ParamItem `refreshable:"false"`
	TieredLoadingResourceFactor     ParamItem `refreshable:"false"`
	TieredLoadingTimeoutMs          ParamItem `refreshable:"true"`
	TieredWarmupLoadingTimeoutMs    ParamItem `refreshable:"true"`
	StorageUsageTrackingEnabled     ParamItem `refreshable:"true"`
	TieredRejectRemoteVectorOutput  ParamItem `refreshable:"true"`
	TieredLazyIndexSlotEnabled      ParamItem `refreshable:"true"`
	TieredLazyColumnGroupEnabled    ParamItem `refreshable:"true"`
	TieredLazyBloomFilterEnabled    ParamItem `refreshable:"true"`

	KnowhereScoreConsistency ParamItem `refreshable:"false"`

	// memory limit
	LoadMemoryUsageFactor               ParamItem `refreshable:"true"`
	OverloadedMemoryThresholdPercentage ParamItem `refreshable:"false"`

	// enable disk
	EnableDisk             ParamItem `refreshable:"true"`
	DiskCapacityLimit      ParamItem `refreshable:"true"`
	MaxDiskUsagePercentage ParamItem `refreshable:"true"`
	DiskCacheCapacityLimit ParamItem `refreshable:"true"`

	// cache limit
	// Deprecated: Never used
	CacheMemoryLimit ParamItem `refreshable:"false"`
	// Deprecated: Since 2.6.0, use local storage path instead
	MmapDirPath ParamItem `refreshable:"false"`
	// Deprecated: Since 2.4.7, use `MmapVectorField`/`MmapVectorIndex`/`MmapScalarField`/`MmapScalarIndex` instead
	MmapEnabled                         ParamItem `refreshable:"false"`
	MmapVectorField                     ParamItem `refreshable:"false"`
	MmapVectorIndex                     ParamItem `refreshable:"false"`
	MmapScalarField                     ParamItem `refreshable:"false"`
	MmapScalarIndex                     ParamItem `refreshable:"false"`
	MmapPopulate                        ParamItem `refreshable:"false"`
	MmapWriteback                       ParamItem `refreshable:"true"`
	MmapJSONStats                       ParamItem `refreshable:"false"`
	GrowingMmapEnabled                  ParamItem `refreshable:"false"`
	FixedFileSizeForMmapManager         ParamItem `refreshable:"false"`
	MaxMmapDiskPercentageForMmapManager ParamItem `refreshable:"false"`

	IndexOffsetCacheEnabled            ParamItem `refreshable:"true"`
	PreferFieldDataWhenIndexHasRawData ParamItem `refreshable:"false"`

	ReadAheadPolicy     ParamItem `refreshable:"false"`
	ChunkCacheWarmingUp ParamItem `refreshable:"true"`

	MaxUnsolvedQueueSize   ParamItem `refreshable:"true"`
	MaxQueueWaitRatio      ParamItem `refreshable:"true"`
	MaxQueueWait           ParamItem `refreshable:"true"`
	QueueWaitSustainWindow ParamItem `refreshable:"true"`
	MaxGpuReadConcurrency  ParamItem `refreshable:"false"`
	MaxGroupNQ             ParamItem `refreshable:"true"`
	NQMergeRatio           ParamItem `refreshable:"true"`
	MaxDeadlineMergeGap    ParamItem `refreshable:"true"`
	TopKMergeRatio         ParamItem `refreshable:"true"`
	CPURatio               ParamItem `refreshable:"true"`
	GracefulStopTimeout    ParamItem `refreshable:"false"`
	MigrateDataTimeout     ParamItem `refreshable:"false"`

	EnableResultZeroCopy ParamItem `refreshable:"true"`

	// tsafe
	MaxTimestampLag           ParamItem `refreshable:"true"`
	DowngradeTsafe            ParamItem `refreshable:"true"`
	WaitTsafeStallTimeout     ParamItem `refreshable:"true"`
	CatchUpStreamingDataTsLag ParamItem `refreshable:"true"`

	// delete buffer
	MaxSegmentDeleteBuffer ParamItem `refreshable:"false"`
	DeleteBufferBlockSize  ParamItem `refreshable:"false"`

	// delta forward
	LevelZeroForwardPolicy             ParamItem `refreshable:"true"`
	StreamingDeltaForwardPolicy        ParamItem `refreshable:"true"`
	ForwardBatchSize                   ParamItem `refreshable:"true"`
	DelegatorPostLoadConcurrencyFactor ParamItem `refreshable:"true"`

	// loader
	DeltaDataExpansionRate      ParamItem `refreshable:"true"`
	JSONKeyStatsExpansionFactor ParamItem `refreshable:"true"`
	TextIndexExpansionFactor    ParamItem `refreshable:"true"`
	DiskSizeFetchInterval       ParamItem `refreshable:"false"`

	// schedule task policy.
	SchedulePolicyName                    ParamItem `refreshable:"false"`
	SchedulePolicyTaskQueueExpire         ParamItem `refreshable:"true"`
	SchedulePolicyTaskDeadlineAdvance     ParamItem `refreshable:"true"`
	SchedulePolicyTaskCleanupInterval     ParamItem `refreshable:"true"`
	SchedulePolicyEnableCrossUserGrouping ParamItem `refreshable:"true"`
	SchedulePolicyMaxPendingTaskPerUser   ParamItem `refreshable:"true"`

	// These items resolve CPU factors to worker counts before callers read them.
	SearchPoolSize         ParamItem `refreshable:"true"`
	SearchFanoutPoolSize   ParamItem `refreshable:"true"`
	SearchPrefetchPoolSize ParamItem `refreshable:"true"`
	LoadPoolSize           ParamItem `refreshable:"true"`
	AsyncLoadExecutorSize  ParamItem `refreshable:"true"`

	// ChainPoolSizeFactor bounds native chain execution independently of SQPool.
	ChainPoolSizeFactor ParamItem `refreshable:"true"`

	// MutatePoolSizeFactor controls the size of the online-write CGO pool
	// (segment Insert/Delete) as CPUNum * factor. The mutate pool is isolated
	// from load/management work so segment loading cannot starve online writes.
	MutatePoolSizeFactor ParamItem `refreshable:"true"`

	// DynamicPoolSizeFactor controls the size of the dynamic CGO pool
	// (segment create/release/statistics/index-info) as CPUNum * factor.
	DynamicPoolSizeFactor ParamItem `refreshable:"true"`

	// DeletePoolSizeFactor controls the size of the DeleteBatch dispatch pool
	// as CPUNum * factor.
	DeletePoolSizeFactor ParamItem `refreshable:"true"`

	DiskWriteMode                   ParamItem `refreshable:"true"`
	DiskWriteBufferSizeKb           ParamItem `refreshable:"true"`
	LocalFileIOThreadPoolSizeFactor ParamItem `refreshable:"true"`

	DiskWriteRateLimiterRefillPeriodUs      ParamItem `refreshable:"true"`
	DiskWriteRateLimiterAvgKBps             ParamItem `refreshable:"true"`
	DiskWriteRateLimiterMaxBurstKBps        ParamItem `refreshable:"true"`
	DiskWriteRateLimiterHighPriorityRatio   ParamItem `refreshable:"true"`
	DiskWriteRateLimiterMiddlePriorityRatio ParamItem `refreshable:"true"`
	DiskWriteRateLimiterLowPriorityRatio    ParamItem `refreshable:"true"`

	LoadMaxInflightRatio ParamItem `refreshable:"true"`

	// LoadMaxPendingPlans bounds Go physical preparation until execution starts.
	LoadMaxPendingPlans ParamItem `refreshable:"true"`

	// Load settings are internal and independent of the persisted storage format.
	LoadAsyncReadEnabled             ParamItem `refreshable:"true"`
	LoadTransientBudgetBytes         ParamItem `refreshable:"true"`
	LoadAdmissionSlots               ParamItem `refreshable:"true"`
	LoadFieldDataCellTargetSizeBytes ParamItem `refreshable:"true"`
	LoadFieldDataReadWindowSizeBytes ParamItem `refreshable:"true"`
	LoadSequenceQueueEnabled         ParamItem `refreshable:"false"`
	LoadSchedulingWeights            ParamItem `refreshable:"true"`

	EnableWorkerSQCostMetrics ParamItem `refreshable:"true"`

	ExprEvalBatchSize ParamItem `refreshable:"false"`

	// delete snapshot dump batch size
	DeleteDumpBatchSize ParamItem `refreshable:"false"`

	// delete snapshot optimization
	EnableLatestDeleteSnapshotOptimization ParamItem `refreshable:"true"`

	// expr cache
	ExprResCacheEnabled                      ParamItem `refreshable:"true"`
	ExprResCacheMode                         ParamItem `refreshable:"true"`
	ExprResCacheMinEvalDurationUs            ParamItem `refreshable:"true"`
	ExprResCacheAdmissionThreshold           ParamItem `refreshable:"true"`
	ExprResCacheMaterializationMaxBytes      ParamItem `refreshable:"true"`
	ExprResCacheMemMaxBytes                  ParamItem `refreshable:"true"`
	ExprResCacheMemCompressionEnabled        ParamItem `refreshable:"true"`
	ExprResCacheDiskMaxBytes                 ParamItem `refreshable:"true"`
	ExprResCacheDiskMaxFileSizeBytes         ParamItem `refreshable:"true"`
	ExprResCacheSingleFlightEnabled          ParamItem `refreshable:"true"`
	ExprResCacheSingleFlightMaxWaitMs        ParamItem `refreshable:"true"`
	ExprResCacheSingleFlightMaxFlights       ParamItem `refreshable:"true"`
	ExprResCacheSingleFlightMaxWaiters       ParamItem `refreshable:"true"`
	ExprResCacheSingleFlightMaxWaitersPerKey ParamItem `refreshable:"true"`

	// pipeline
	CleanExcludeSegInterval ParamItem `refreshable:"false"`
	FlowGraphMaxQueueLength ParamItem `refreshable:"false"`
	FlowGraphMaxParallelism ParamItem `refreshable:"false"`
	DMLMicroBatchMaxMsgNum  ParamItem `refreshable:"true"`

	MemoryIndexLoadPredictMemoryUsageFactor ParamItem `refreshable:"true"`
	EnableSegmentPrune                      ParamItem `refreshable:"true"`
	EnableClusterIndexPrune                 ParamItem `refreshable:"true"`
	DefaultSegmentFilterRatio               ParamItem `refreshable:"true"`
	UseStreamComputing                      ParamItem `refreshable:"false"`
	QueryStreamBatchSize                    ParamItem `refreshable:"false"`
	QueryStreamMaxBatchSize                 ParamItem `refreshable:"false"`

	// BF
	EnableSegmentFilter            ParamItem `refreshable:"true"`
	SkipGrowingSegmentBF           ParamItem `refreshable:"true"`
	BloomFilterApplyParallelFactor ParamItem `refreshable:"true"`

	// worker
	WorkerPoolingSize ParamItem `refreshable:"false"`

	// Json Key Stats
	EnabledGrowingSegmentJSONKeyStats ParamItem `refreshable:"false"`

	// Idf Oracle
	IDFPreload             ParamItem `refreshable:"true"`
	IDFReadBufferSize      ParamItem `refreshable:"true"`
	BM25StatsBytesPerEntry ParamItem `refreshable:"true"`
	// partial search
	PartialResultRequiredDataRatio ParamItem `refreshable:"true"`

	// output fields take
	InternalCollectionUseTakeForOutput ParamItem `refreshable:"true"`
	ExternalCollectionUseTakeForOutput ParamItem `refreshable:"true"`
	TakeForOutputResultCountLimit      ParamItem `refreshable:"true"`
	ExternalCollectionSamplePerSegment ParamItem `refreshable:"true"`
	ExternalCollectionSampleRows       ParamItem `refreshable:"true"`
	StringJSONMemoryFactor             ParamItem `refreshable:"true"`
	ExternalCollectionRawDataFactor    ParamItem `refreshable:"true"`

	// query view recovery
}

func formatDurationWithMillisecondFallback(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return v
	}
	if _, err := time.ParseDuration(v); err == nil {
		return v
	}
	if _, err := strconv.ParseFloat(v, 64); err == nil {
		return v + "ms"
	}
	return v
}

// DiskWriterSettings holds the values passed to one native configuration update.
type DiskWriterSettings struct {
	Mode                string
	BufferSizeKb        uint64
	Workers             int
	RefillPeriodUs      int64
	MaxBurstKBps        int64
	AvgKBps             int64
	HighPriorityRatio   int
	MiddlePriorityRatio int
	LowPriorityRatio    int
}

// ResolveDiskWriterSettings bypasses the numeric cache. A legacy key can
// change while the primary key used to validate cached values stays unchanged.
func (p *queryNodeConfig) ResolveDiskWriterSettings() DiskWriterSettings {
	return DiskWriterSettings{
		Mode:                p.DiskWriteMode.GetValue(),
		BufferSizeKb:        getAsUint64(p.DiskWriteBufferSizeKb.GetValue()),
		Workers:             p.LocalFileIOWorkers(),
		RefillPeriodUs:      getAsInt64(p.DiskWriteRateLimiterRefillPeriodUs.GetValue()),
		MaxBurstKBps:        getAsInt64(p.DiskWriteRateLimiterMaxBurstKBps.GetValue()),
		AvgKBps:             getAsInt64(p.DiskWriteRateLimiterAvgKBps.GetValue()),
		HighPriorityRatio:   getAsInt(p.DiskWriteRateLimiterHighPriorityRatio.GetValue()),
		MiddlePriorityRatio: getAsInt(p.DiskWriteRateLimiterMiddlePriorityRatio.GetValue()),
		LowPriorityRatio:    getAsInt(p.DiskWriteRateLimiterLowPriorityRatio.GetValue()),
	}
}

// ResolveLoadAdmissionLimits returns QueryNode's effective byte and slot limits.
// The declared defaults apply only to async loading. Use the lookup's missing
// status, not its numeric value, so explicit values (including 0) always win.
func (p *queryNodeConfig) ResolveLoadAdmissionLimits(asyncEnabled bool) (budgetBytes, slots int64) {
	resolve := func(item *ParamItem) int64 {
		value, err := item.get()
		if err != nil && !asyncEnabled {
			return 0
		}
		return getAsInt64(value)
	}
	return resolve(&p.LoadTransientBudgetBytes), resolve(&p.LoadAdmissionSlots)
}

func (p *queryNodeConfig) init(base *BaseTable, storage *LocalStorageConfig) {
	p.MaterializeCodec = ParamItem{
		Key:          "queryNode.materialize.codec",
		Version:      "3.1.0",
		DefaultValue: "none",
		Doc: "Compression of the Materialize body (Arrow IPC, per buffer). grpc.client.* does not " +
			"apply to the reply, which is sent without gRPC compression. Case-insensitive; any other " +
			"value means none. none: never; zstd: zstd " +
			"for every buffer that saves at least 10%, except replies that carry a vector column or " +
			"are under queryNode.materialize.zstdMinBodySize, which go raw.",
		Export: false,
	}
	p.MaterializeCodec.Init(base.mgr)

	p.MaterializeZstdMinBodySize = ParamItem{
		Key:          "queryNode.materialize.zstdMinBodySize",
		Version:      "3.1.0",
		DefaultValue: "16384",
		Doc: "Under Materialize codec zstd, the uncompressed bytes below which a reply goes raw; " +
			"replies with a vector column also go raw. Accepts a size unit (16KB). 0 compresses every " +
			"reply, vectors included, for clusters that pay for bytes more than for CPU; a negative or " +
			"unparsable value means the default.",
		Export: false,
	}
	p.MaterializeZstdMinBodySize.Init(base.mgr)

	p.StrictGroupStrategy = ParamItem{
		Key:     "queryNode.groupBy.strictGroupStrategy",
		Version: "2.6.23", DefaultValue: "per_group", Export: true,
		Doc: "Strict group completion strategy: original or per_group. Independent phase-one and refinement controls still apply to original.",
	}
	p.StrictGroupStrategy.Init(base.mgr)
	p.StrictGroupPhase1CandidateWeight = ParamItem{
		Key:     "queryNode.groupBy.strictGroupPhase1CandidateWeight",
		Version: "2.6.23", DefaultValue: "0", Export: true,
		Doc: "Strict group phase-one consumer Next limit is topk * group_size * weight; zero disables truncation. Overflow saturates at INT64_MAX. Only group discovery is limited; completion is not. May reduce recall.",
	}
	p.StrictGroupPhase1CandidateWeight.Init(base.mgr)
	p.StrictGroupSkipRefine = ParamItem{
		Key:     "queryNode.groupBy.strictGroupSkipRefine",
		Version: "2.6.23", DefaultValue: "false", Export: true,
		Doc: "Skip query-time refinement consistently in both phases of single-query strict grouping with group size greater than one. May reduce recall.",
	}
	p.StrictGroupSkipRefine.Init(base.mgr)
	p.IDFPreload = ParamItem{
		Key:          "queryNode.idfOracle.preload",
		Version:      "2.6.8",
		Export:       true,
		DefaultValue: "true",
		Doc:          "Whether to parse and merge BM25 stats into current during load before first target. When false, stats are only written to disk and loaded on first SyncDistribution.",
	}
	p.IDFPreload.Init(base.mgr)

	p.IDFReadBufferSize = ParamItem{
		Key:          "queryNode.idfOracle.readBufferSize",
		Version:      "2.6.14",
		Export:       true,
		DefaultValue: "4194304",
		Doc:          "Read buffer size in bytes for streaming BM25 stats from remote storage. Reduces per-read overhead through the storage SDK.",
	}
	p.IDFReadBufferSize.Init(base.mgr)

	p.BM25StatsBytesPerEntry = ParamItem{
		Key:          "queryNode.idfOracle.bm25StatsBytesPerEntry",
		Version:      "2.6.15",
		Export:       true,
		DefaultValue: "20",
		Doc:          "Estimated memory cost (bytes) per entry in BM25 stats rowsWithToken map for memory accounting. Empirical measurement: 12-19.5 bytes/entry depending on map fill ratio. Increase if cache eviction is too lax; decrease to load more segments concurrently.",
	}
	p.BM25StatsBytesPerEntry.Init(base.mgr)

	p.SoPath = ParamItem{
		Key:          "queryNode.soPath",
		Version:      "2.3.0",
		DefaultValue: "",
	}
	p.SoPath.Init(base.mgr)

	p.FlowGraphMaxQueueLength = ParamItem{
		Key:          "queryNode.dataSync.flowGraph.maxQueueLength",
		Version:      "2.0.0",
		DefaultValue: "16",
		Doc:          "The maximum size of task queue cache in flow graph in query node.",
		Export:       true,
	}
	p.FlowGraphMaxQueueLength.Init(base.mgr)

	p.FlowGraphMaxParallelism = ParamItem{
		Key:          "queryNode.dataSync.flowGraph.maxParallelism",
		Version:      "2.0.0",
		DefaultValue: "1024",
		Doc:          "Maximum number of tasks executed in parallel in the flowgraph",
		Export:       true,
	}
	p.FlowGraphMaxParallelism.Init(base.mgr)

	p.DMLMicroBatchMaxMsgNum = ParamItem{
		Key:          "queryNode.dataSync.dmlMicroBatch.maxMsgNum",
		Version:      "3.0.0",
		DefaultValue: "8",
		Doc:          "Maximum number of DML messages in one micro-batch drained by query node data sync pipeline. The batcher only drains already buffered messages and does not wait for more messages.",
		Export:       true,
	}
	p.DMLMicroBatchMaxMsgNum.Init(base.mgr)

	p.StatsPublishInterval = ParamItem{
		Key:          "queryNode.stats.publishInterval",
		Version:      "2.0.0",
		DefaultValue: "1000",
		Doc:          "The interval that query node publishes the node statistics information, including segment status, cpu usage, memory usage, health status, etc. Unit: ms.",
		Export:       true,
	}
	p.StatsPublishInterval.Init(base.mgr)

	p.TieredWarmupScalarField = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.warmup.scalarField",
		Version:      "2.6.0",
		DefaultValue: "sync",
		Doc: `options: sync, async, disable.
Specifies the timing for warming up the Tiered Storage cache.
- "sync": data will be loaded into the cache before a segment is considered loaded.
- "async": data will be loaded into the cache asynchronously in the background after a segment is loaded.
- "disable": data will not be proactively loaded into the cache, and loaded only if needed by search/query tasks.
Defaults to "sync", except for vector field which defaults to "disable".`,
		Export: true,
	}
	p.TieredWarmupScalarField.Init(base.mgr)

	p.TieredWarmupScalarIndex = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.warmup.scalarIndex",
		Version:      "2.6.0",
		DefaultValue: "sync",
		Doc: `options: sync, async, disable.
Cache warmup for scalar indexes and the system PK index.
Defaults to "sync".`,
		Export: true,
	}
	p.TieredWarmupScalarIndex.Init(base.mgr)

	p.TieredWarmupVectorField = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.warmup.vectorField",
		Version:      "2.6.0",
		DefaultValue: "disable",
		Doc:          `cache warmup for vector field raw data is by default disabled.`,
		Export:       true,
	}
	p.TieredWarmupVectorField.Init(base.mgr)

	p.TieredWarmupVectorIndex = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.warmup.vectorIndex",
		Version:      "2.6.0",
		DefaultValue: "sync",
		Export:       true,
	}
	p.TieredWarmupVectorIndex.Init(base.mgr)

	p.TieredLazyIndexSlotEnabled = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.lazyIndexSlotEnabled",
		Version:      "3.0.5",
		DefaultValue: "false",
		Doc:          "When enabled, sealed scalar, vector, and text index translators and cache slots with warmup=disable are created on first access instead of segment load.",
		Export:       true,
	}
	p.TieredLazyIndexSlotEnabled.Init(base.mgr)

	p.TieredLazyColumnGroupEnabled = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.lazyColumnGroupEnabled",
		Version:      "3.0.3",
		DefaultValue: "false",
		Doc:          "When enabled, Storage V3 manifest fields with warmup=disable and no load-time side effects defer projected ChunkReader, translator, and cache creation until first access.",
		Export:       true,
	}
	p.TieredLazyColumnGroupEnabled.Init(base.mgr)

	p.TieredLazyBloomFilterEnabled = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.lazyBloomFilterEnabled",
		Version:      "3.0.7",
		DefaultValue: "false",
		Doc:          "Defer ordinary sealed segment Bloom filter loading in QueryView until the first primary-key check.",
		Export:       true,
	}
	p.TieredLazyBloomFilterEnabled.Init(base.mgr)

	p.TieredEvictionEnabled = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.evictionEnabled",
		Version:      "2.6.0",
		DefaultValue: "false",
		Forbidden:    true,
		Doc: `Enable eviction for Tiered Storage. Defaults to false.
Note that if eviction is enabled, cache data loaded during sync warmup is also subject to eviction.`,
		Export: true,
	}
	p.TieredEvictionEnabled.Init(base.mgr)

	p.TieredEvictableMemoryCacheRatio = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.evictableMemoryCacheRatio",
		Version:      "2.6.0",
		DefaultValue: "0.3",
		Forbidden:    true,
		Formatter: func(v string) string {
			ratio := getAsFloat(v)
			if ratio < 0 || ratio > 1 {
				return "1.0"
			}
			return fmt.Sprintf("%f", ratio)
		},
		Doc: `This ratio estimates how much evictable memory can be cached.
The higher the ratio, the more physical memory is reserved for evictable memory,
resulting in fewer evictions but fewer segments can be loaded.
Conversely, a lower ratio results in more evictions but allows more segments to be loaded.
This parameter is only valid when eviction is enabled.
It defaults to 0.3 (meaning about 30% of evictable in-memory data can be cached), with a valid range of [0.0, 1.0].`,
		Export: false, // TODO: disabled for now, no need to export
	}
	p.TieredEvictableMemoryCacheRatio.Init(base.mgr)

	p.TieredEvictableDiskCacheRatio = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.evictableDiskCacheRatio",
		Version:      "2.6.0",
		DefaultValue: "0.3",
		Forbidden:    true,
		Formatter: func(v string) string {
			ratio := getAsFloat(v)
			if ratio < 0 || ratio > 1 {
				return "1.0"
			}
			return fmt.Sprintf("%f", ratio)
		},
		Doc: `This ratio estimates how much evictable disk space can be cached.
The higher the ratio, the more physical disk space is reserved for evictable disk usage,
resulting in fewer evictions but fewer segments can be loaded.
Conversely, a lower ratio results in more evictions but allows more segments to be loaded.
This parameter is only valid when eviction is enabled.
It defaults to 0.3 (meaning about 30% of evictable on-disk data can be cached), with a valid range of [0.0, 1.0].`,
		Export: false, // TODO: disabled for now, no need to export
	}
	p.TieredEvictableDiskCacheRatio.Init(base.mgr)

	p.TieredMemoryLowWatermarkRatio = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.memoryLowWatermarkRatio",
		Version:      "2.6.0",
		DefaultValue: "0.75",
		Forbidden:    true,
		Formatter: func(v string) string {
			ratio := getAsFloat(v)
			if ratio < 0 || ratio > 1 {
				return "0.75"
			}
			return fmt.Sprintf("%f", ratio)
		},
		Doc: `If evictionEnabled is true, a background thread will run every evictionIntervalMs to determine if an
eviction is necessary and the amount of data to evict from memory/disk.
- If the current memory/disk usage exceeds the high watermark, an eviction will be triggered to evict data from memory/disk
  until the memory/disk usage is below the low watermark.
- Disk watermark ratios are fractions of the effective local-storage disk capacity, not fractions of
  queryNode.maxDiskUsagePercentage. They must satisfy diskLowWatermarkRatio <= diskHighWatermarkRatio <=
  queryNode.maxDiskUsagePercentage / 100. When lowering queryNode.maxDiskUsagePercentage, adjust the
  disk watermarks as needed to preserve this ordering.
- The max amount of memory/disk that can be used for cache is controlled by
  queryCoord.overloadedMemoryThresholdPercentage and queryNode.maxDiskUsagePercentage.`,
		Export: true,
	}
	p.TieredMemoryLowWatermarkRatio.Init(base.mgr)

	p.TieredMemoryHighWatermarkRatio = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.memoryHighWatermarkRatio",
		Version:      "2.6.0",
		DefaultValue: "0.8",
		Forbidden:    true,
		Formatter: func(v string) string {
			ratio := getAsFloat(v)
			if ratio < 0 || ratio > 1 {
				return "0.8"
			}
			return fmt.Sprintf("%f", ratio)
		},
		Export: true,
	}
	p.TieredMemoryHighWatermarkRatio.Init(base.mgr)

	p.TieredDiskLowWatermarkRatio = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.diskLowWatermarkRatio",
		Version:      "2.6.0",
		DefaultValue: "0.75",
		Forbidden:    true,
		Formatter: func(v string) string {
			ratio := getAsFloat(v)
			if ratio < 0 || ratio > 1 {
				return "0.75"
			}
			return fmt.Sprintf("%f", ratio)
		},
		Export: true,
	}
	p.TieredDiskLowWatermarkRatio.Init(base.mgr)

	p.TieredDiskHighWatermarkRatio = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.diskHighWatermarkRatio",
		Version:      "2.6.0",
		DefaultValue: "0.8",
		Forbidden:    true,
		Formatter: func(v string) string {
			ratio := getAsFloat(v)
			if ratio < 0 || ratio > 1 {
				return "0.8"
			}
			return fmt.Sprintf("%f", ratio)
		},
		Export: true,
	}
	p.TieredDiskHighWatermarkRatio.Init(base.mgr)

	p.TieredCacheTouchWindowMs = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.cacheTouchWindowMs",
		Version:      "2.6.0",
		DefaultValue: "3000",
		Forbidden:    true,
		Formatter: func(v string) string {
			window := getAsInt64(v)
			if window < 0 {
				return "3000"
			}
			return fmt.Sprintf("%d", window)
		},
		Doc:    "Min interval in milliseconds for update a cache entry's hotness. If a cache entry is frequently accessed, it will be moved to the head of the cache at most once every cacheTouchWindowMs.",
		Export: false,
	}
	p.TieredCacheTouchWindowMs.Init(base.mgr)

	p.TieredBackgroundEvictionEnabled = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.backgroundEvictionEnabled",
		Version:      "2.6.2",
		DefaultValue: "false",
		Forbidden:    true,
		Doc: `Enable background eviction for Tiered Storage. Defaults to false.
Background eviction is used to do periodic eviction in a separate thread.
And it will only work when both 'evictionEnabled' and 'backgroundEvictionEnabled' are set to 'true'.`,
		Export: true,
	}
	p.TieredBackgroundEvictionEnabled.Init(base.mgr)

	p.TieredEvictionIntervalMs = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.evictionIntervalMs",
		Version:      "2.6.0",
		DefaultValue: "1000",
		Forbidden:    true,
		Formatter: func(v string) string {
			window := getAsInt64(v)
			if window < 0 {
				return "1000"
			}
			return fmt.Sprintf("%d", window)
		},
		Doc:    "Interval in milliseconds to run periodic eviction. 'backgroundEvictionEnabled' is required.",
		Export: false,
	}
	p.TieredEvictionIntervalMs.Init(base.mgr)

	p.CacheCellUnaccessedSurvivalTime = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.cacheTtl",
		Version:      "2.6.0",
		DefaultValue: "0",
		Forbidden:    true,
		Formatter: func(v string) string {
			timeout := getAsInt64(v)
			if timeout <= 0 {
				return "0"
			}
			return fmt.Sprintf("%d", timeout)
		},
		Doc: `Time in seconds after which an unaccessed cache cell will be evicted. 'backgroundEvictionEnabled' is required.
If a cached data hasn't been accessed again after this time since its last access, it will be evicted.
If set to 0, time based eviction is disabled.`,
		Export: true,
	}
	p.CacheCellUnaccessedSurvivalTime.Init(base.mgr)

	p.StorageUsageTrackingEnabled = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.storageUsageTrackingEnabled",
		Version:      "2.6.3",
		DefaultValue: "false",
		Doc:          "Enable storage usage tracking for Tiered Storage. Defaults to false.",
		Export:       true,
	}
	p.StorageUsageTrackingEnabled.Init(base.mgr)

	p.TieredRejectRemoteVectorOutput = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.rejectRemoteVectorOutput",
		Version:      "3.0.0",
		DefaultValue: "false",
		Doc:          "When true, search/query fails instead of loading remote vector field data for output fields that are not already cached in local memory or disk.",
		Export:       false,
	}
	p.TieredRejectRemoteVectorOutput.Init(base.mgr)

	p.TieredLoadingResourceFactor = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.loadingResourceFactor",
		Version:      "2.6.0",
		DefaultValue: "1.0",
		Forbidden:    true,
		Formatter: func(v string) string {
			factor := getAsFloat(v)
			if factor < 1.0 {
				return "1.0"
			}
			return fmt.Sprintf("%.2f", factor)
		},
		Doc:    "Loading resource factor for estimating resource during loading.",
		Export: false,
	}
	p.TieredLoadingResourceFactor.Init(base.mgr)

	p.TieredLoadingTimeoutMs = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.loadingTimeoutMs",
		Version:      "2.6.10",
		DefaultValue: "-1",
		Doc:          "Loading timeout in milliseconds for cache slot loading. -1 means no timeout, 0 means immediate failure if resource cannot be reserved, >0 means a specific timeout.",
		Export:       false,
	}
	p.TieredLoadingTimeoutMs.Init(base.mgr)

	p.TieredWarmupLoadingTimeoutMs = ParamItem{
		Key:          "queryNode.segcore.tieredStorage.warmupLoadingTimeoutMs",
		Version:      "2.6.13",
		DefaultValue: "0",
		Doc:          "Loading timeout in milliseconds for cache warmup loading. -1 means no timeout, 0 means immediate failure if resource cannot be reserved, >0 means a specific timeout.",
		Export:       false,
	}
	p.TieredWarmupLoadingTimeoutMs.Init(base.mgr)

	p.EnableDisk = ParamItem{
		Key:          "queryNode.enableDisk",
		Version:      "2.2.0",
		DefaultValue: "false",
		Doc:          "enable querynode load disk index, and search on disk index",
		Export:       true,
	}
	p.EnableDisk.Init(base.mgr)

	p.ChunkRows = ParamItem{
		Key:          "queryNode.segcore.chunkRows",
		Version:      "2.0.0",
		DefaultValue: "128",
		Formatter: func(v string) string {
			if getAsInt(v) < 128 {
				return "128"
			}
			return v
		},
		Doc:    "Row count by which Segcore divides a segment into chunks.",
		Export: true,
	}
	p.ChunkRows.Init(base.mgr)

	p.FmindexCostRatio = ParamItem{
		Key:          "queryNode.fmindexCostRatio",
		Version:      "3.0.0",
		DefaultValue: "0.001",
		Formatter: func(v string) string {
			// The value is pushed to segcore as a C float (float32), and the C++
			// setter asserts it is in (0, 1]. Validate the NARROWED value so a
			// bad config never crashes the query node at init:
			//   - NaN must be rejected explicitly (ParseFloat accepts "NaN", and
			//     both NaN<=0 and NaN>1 are false, so it would slip through);
			//   - a tiny-but-positive float64 like 1e-50 underflows to 0.0f as a
			//     float32 and would trip the `ratio > 0` assert — checking the
			//     float32 value (not the float64) catches it.
			ratio := getAsFloat(v)
			f := float32(ratio)
			if math.IsNaN(ratio) || math.IsInf(ratio, 0) || f <= 0 || f > 1 {
				return "0.001"
			}
			return v
		},
		Doc:    `FM-index count-first guard threshold. An FMINDEX-accelerated LIKE (prefix/infix/suffix and general LIKE with interior wildcards) runs through the index only when occ * sa_sample_rate < fmindexCostRatio * total_tokens; otherwise it falls back to the raw-data scan (all paths are exact, this only picks the cheaper one). For the anchored forms the index answer is exact; for general LIKE it is candidate generation followed by an exact recheck of the candidate rows on the original VARCHAR data. The bound prices only FM locate, not the recheck bytes, so it stays row-length invariant only for the anchored forms; very long rows with unselective fragments may be routed to a path slower than the scan. Must be in (0, 1]; larger favors the index. Default 0.001 is the conservative crossover measured in benchmarks.`,
		Export: true,
	}
	p.FmindexCostRatio.Init(base.mgr)

	p.EnableInterminSegmentIndex = ParamItem{
		Key:          "queryNode.segcore.interimIndex.enableIndex",
		Version:      "2.0.0",
		DefaultValue: "false",
		Doc: `Whether to create a temporary index for growing segments and sealed segments not yet indexed, improving search performance.
Milvus will eventually seals and indexes all segments, but enabling this optimizes search performance for immediate queries following data insertion.
This defaults to true, indicating that Milvus creates temporary index for growing segments and the sealed segments that are not indexed upon searches.`,
		Export: true,
	}
	p.EnableInterminSegmentIndex.Init(base.mgr)

	p.DenseVectorInterminIndexType = ParamItem{
		Key:          "queryNode.segcore.interimIndex.denseVectorIndexType",
		Version:      "2.5.4",
		DefaultValue: "IVF_FLAT_CC",
		Doc:          `Dense vector intermin index type`,
		Export:       true,
	}
	p.DenseVectorInterminIndexType.Init(base.mgr)

	p.InterimIndexSparseIPAlgo = ParamItem{
		Key:          "queryNode.segcore.interimIndex.sparseIPIndexAlgo",
		Version:      "2.6.26",
		DefaultValue: "",
		Formatter:    func(v string) string { return strings.ToUpper(strings.TrimSpace(v)) },
		Doc:          "Sparse IP interim index algorithm for growing and unindexed sealed segments. Empty inherits the collection index parameters. Options: TAAT_NAIVE, DAAT_WAND, DAAT_MAXSCORE, BLOCK_MAX_WAND, BLOCK_MAX_MAXSCORE, SINDI. SINDI requires interimIndex.targetIndexVersion >= 10. Takes effect after restart.",
		Export:       false,
	}
	p.InterimIndexSparseIPAlgo.Init(base.mgr)

	p.InterimIndexSparseBM25Algo = ParamItem{
		Key:          "queryNode.segcore.interimIndex.sparseBM25IndexAlgo",
		Version:      "2.6.26",
		DefaultValue: "",
		Formatter:    func(v string) string { return strings.ToUpper(strings.TrimSpace(v)) },
		Doc:          "Sparse BM25 interim index algorithm for growing and unindexed sealed segments. Empty inherits the collection index parameters. Options: TAAT_NAIVE, DAAT_WAND, DAAT_MAXSCORE, BLOCK_MAX_WAND, BLOCK_MAX_MAXSCORE, SINDI. SINDI requires interimIndex.targetIndexVersion >= 10. Takes effect after restart.",
		Export:       false,
	}
	p.InterimIndexSparseBM25Algo.Init(base.mgr)

	p.InterimIndexRefineQuantType = ParamItem{
		Key:          "queryNode.segcore.interimIndex.refineQuantType",
		Version:      "2.5.6",
		DefaultValue: "NONE",
		Doc:          `Data representation of SCANN_DVR index, options: 'NONE', 'FLOAT16', 'BFLOAT16' and 'UINT8'`,
		Export:       true,
	}
	p.InterimIndexRefineQuantType.Init(base.mgr)

	p.InterimIndexRefineWithQuant = ParamItem{
		Key:          "queryNode.segcore.interimIndex.refineWithQuant",
		Version:      "2.5.6",
		DefaultValue: "true",
		Doc:          `whether to use refineQuantType to refine for faster but loss a little precision`,
		Export:       true,
	}
	p.InterimIndexRefineWithQuant.Init(base.mgr)

	p.KnowhereScoreConsistency = ParamItem{
		Key:          "queryNode.segcore.knowhereScoreConsistency",
		Version:      "2.3.15",
		DefaultValue: "false",
		Doc:          "Enable knowhere strong consistency score computation logic",
		Export:       true,
	}

	p.KnowhereScoreConsistency.Init(base.mgr)

	p.InterimIndexNlist = ParamItem{
		Key:          "queryNode.segcore.interimIndex.nlist",
		Version:      "2.0.0",
		DefaultValue: "128",
		Doc:          "interim index nlist, recommend to set sqrt(chunkRows), must smaller than chunkRows/8",
		Export:       true,
	}
	p.InterimIndexNlist.Init(base.mgr)

	p.InterimIndexMemExpandRate = ParamItem{
		Key:          "queryNode.segcore.interimIndex.memExpansionRate",
		Version:      "2.0.0",
		DefaultValue: "1.15",
		Doc:          "extra memory needed by building interim index",
		Export:       true,
	}
	p.InterimIndexMemExpandRate.Init(base.mgr)

	p.InterimIndexGrowingBuildThreadRate = ParamItem{
		Key:          "queryNode.segcore.interimIndex.growingBuildThreadRate",
		Version:      "3.0.1",
		DefaultValue: "0",
		Doc:          "The ratio of the interim index build thread pool that one growing segment index build may use, resolved as round(rate * pool size) and clamped to [1, pool size]. 0 means single threaded",
		Export:       true,
	}
	p.InterimIndexGrowingBuildThreadRate.Init(base.mgr)

	p.InterimIndexTargetIndexVersion = ParamItem{
		Key:          "queryNode.segcore.interimIndex.targetIndexVersion",
		Version:      "2.6.23",
		DefaultValue: "10",
		PanicIfEmpty: true,
		Doc:          "Target index version for growing and sealed interim indexes. -1 uses Knowhere's current index version. At startup, Milvus rejects a version unsupported by the local Knowhere build.",
		Export:       false,
	}
	p.InterimIndexTargetIndexVersion.Init(base.mgr)

	p.MultipleChunkedEnable = ParamItem{
		Key:          "queryNode.segcore.multipleChunkedEnable",
		Version:      "2.0.0",
		DefaultValue: "true",
		Doc:          "Deprecated. Enable multiple chunked search",
		Export:       true,
	}
	p.MultipleChunkedEnable.Init(base.mgr)

	p.EnableGeometryCache = ParamItem{
		Key:          "queryNode.segcore.enableGeometryCache",
		Version:      "2.6.5",
		DefaultValue: "false",
		Doc:          "Enable geometry cache for geometry data",
		Export:       true,
	}
	p.EnableGeometryCache.Init(base.mgr)

	p.EnableGISSplitFusion = ParamItem{
		Key:          "queryNode.segcore.enableGISSplitFusion",
		Version:      "2.6.6",
		DefaultValue: "true",
		Doc:          "Enable GIS filter coarse/refine split + same-column fusion optimization",
		Export:       true,
	}
	p.EnableGISSplitFusion.Init(base.mgr)

	p.InterimIndexNProbe = ParamItem{
		Key:     "queryNode.segcore.interimIndex.nprobe",
		Version: "2.0.0",
		Formatter: func(v string) string {
			defaultNprobe := p.InterimIndexNlist.GetAsInt64() / 8
			nprobe := getAsInt64(v)
			if nprobe == 0 {
				nprobe = defaultNprobe
			}
			if nprobe > p.InterimIndexNlist.GetAsInt64() {
				return p.InterimIndexNlist.GetValue()
			}
			return strconv.FormatInt(nprobe, 10)
		},
		Doc:    "nprobe to search small index, based on your accuracy requirement, must smaller than nlist",
		Export: true,
	}
	p.InterimIndexNProbe.Init(base.mgr)

	p.InterimIndexSubDim = ParamItem{
		Key:          "queryNode.segcore.interimIndex.subDim",
		Version:      "2.5.4",
		DefaultValue: "2",
		Doc:          "interim index sub dim, recommend to (subDim % vector dim == 0)",
		Export:       true,
	}
	p.InterimIndexSubDim.Init(base.mgr)

	p.InterimIndexRefineRatio = ParamItem{
		Key:     "queryNode.segcore.interimIndex.refineRatio",
		Version: "2.5.4",
		Formatter: func(v string) string {
			if getAsFloat(v) < 1.0 {
				return "1.0"
			}
			return v
		},
		DefaultValue: "2.0",
		Doc:          "interim index parameters, should set to be >= 1.0",
		Export:       true,
	}
	p.InterimIndexRefineRatio.Init(base.mgr)

	p.InterimIndexBuildRatio = ParamItem{
		Key:     "queryNode.segcore.interimIndex.indexBuildRatio",
		Version: "2.5.18",
		Formatter: func(v string) string {
			if getAsFloat(v) > 1.0 {
				return "0.1"
			}
			return v
		},
		DefaultValue: "0.1",
		Doc:          "the ratio of building interim index rows count with max row count of a flush segment, should set to be < 1.0",
		Export:       true,
	}
	p.InterimIndexBuildRatio.Init(base.mgr)

	p.InterimIndexAsyncBuild = ParamItem{
		Key:          "queryNode.segcore.interimIndex.asyncGrowingBuild",
		Version:      "3.0.8",
		DefaultValue: "false",
		Doc: `build the first growing interim index in a background pool instead of on the insert path.
Hot-updatable; a change only affects growing segments created afterwards.
Set true to enable the asynchronous build; false keeps the legacy synchronous build.`,
		Export: true,
	}
	p.InterimIndexAsyncBuild.Init(base.mgr)

	p.InterimIndexAsyncFinalizeBudgetMs = ParamItem{
		Key:          "queryNode.segcore.interimIndex.asyncGrowingFinalizeBudgetMs",
		Version:      "3.0.8",
		DefaultValue: "20",
		Formatter: func(v string) string {
			if getAsInt(v) <= 0 {
				return "20"
			}
			return v
		},
		Doc: `maximum estimated time in milliseconds allowed for the final locked catch-up of an async growing interim index.
Hot-updatable; a change only affects growing segments created afterwards.`,
		Export: true,
	}
	p.InterimIndexAsyncFinalizeBudgetMs.Init(base.mgr)

	p.InterimIndexAsyncCatchupDeadlineMs = ParamItem{
		Key:          "queryNode.segcore.interimIndex.asyncGrowingCatchupDeadlineMs",
		Version:      "3.0.8",
		DefaultValue: "30000",
		Formatter: func(v string) string {
			if getAsInt(v) <= 0 {
				return "30000"
			}
			return v
		},
		Doc: `maximum total time in milliseconds for async growing interim-index catch-up after the first build.
When the deadline expires before the final gap fits the finalize budget, the unpublished index is discarded and the segment permanently falls back to raw search.
Hot-updatable; a change only affects growing segments created afterwards.`,
		Export: true,
	}
	p.InterimIndexAsyncCatchupDeadlineMs.Init(base.mgr)

	p.LoadMemoryUsageFactor = ParamItem{
		Key:          "queryNode.loadMemoryUsageFactor",
		Version:      "2.0.0",
		DefaultValue: "2",
		PanicIfEmpty: true,
		Doc:          "The multiply factor of calculating the memory usage while loading segments",
		Export:       true,
	}
	p.LoadMemoryUsageFactor.Init(base.mgr)

	p.OverloadedMemoryThresholdPercentage = ParamItem{
		Key:          "queryCoord.overloadedMemoryThresholdPercentage",
		Version:      "2.0.0",
		DefaultValue: "90",
		PanicIfEmpty: true,
		Formatter: func(v string) string {
			return fmt.Sprintf("%f", getAsFloat(v)/100)
		},
	}
	p.OverloadedMemoryThresholdPercentage.Init(base.mgr)

	p.CacheMemoryLimit = ParamItem{
		Key:          "queryNode.cache.memoryLimit",
		Version:      "2.0.0",
		DefaultValue: "2147483648",
		PanicIfEmpty: true,
		Doc:          "Deprecated: 2 GB, 2 * 1024 *1024 *1024",
		Export:       true,
	}
	p.CacheMemoryLimit.Init(base.mgr)

	p.MmapDirPath = ParamItem{
		Key:          "queryNode.mmap.mmapDirPath",
		Version:      "2.3.0",
		DefaultValue: "",
		FallbackKeys: []string{"queryNode.mmapDirPath"},
		Doc:          "Deprecated: The folder that storing data files for mmap, setting to a path will enable Milvus to load data with mmap",
		Formatter: func(v string) string {
			if len(v) == 0 {
				return path.Join(storage.startupPath(), "mmap")
			}
			return v
		},
	}
	p.MmapDirPath.Init(base.mgr)

	p.MmapEnabled = ParamItem{
		Key:          "queryNode.mmap.mmapEnabled",
		Version:      "2.4.0",
		DefaultValue: "false",
		FallbackKeys: []string{"queryNode.mmapEnabled"},
		Doc:          "Deprecated: Enable mmap for loading data, including vector/scalar data and index",
		Export:       false,
	}
	p.MmapEnabled.Init(base.mgr)

	p.MmapVectorField = ParamItem{
		Key:          "queryNode.mmap.vectorField",
		Version:      "2.4.7",
		DefaultValue: "true",
		Formatter: func(originValue string) string {
			if p.MmapEnabled.GetAsBool() {
				return "true"
			}
			return originValue
		},
		Doc:    "Enable mmap for loading vector data",
		Export: true,
	}
	p.MmapVectorField.Init(base.mgr)

	p.MmapVectorIndex = ParamItem{
		Key:          "queryNode.mmap.vectorIndex",
		Version:      "2.4.7",
		DefaultValue: "false",
		Formatter: func(originValue string) string {
			if p.MmapEnabled.GetAsBool() {
				return "true"
			}
			return originValue
		},
		Doc:    "Enable mmap for loading vector index",
		Export: true,
	}
	p.MmapVectorIndex.Init(base.mgr)

	p.MmapScalarField = ParamItem{
		Key:          "queryNode.mmap.scalarField",
		Version:      "2.4.7",
		DefaultValue: "false",
		Formatter: func(originValue string) string {
			if p.MmapEnabled.GetAsBool() {
				return "true"
			}
			return originValue
		},
		Doc:    "Enable mmap for loading scalar data",
		Export: true,
	}
	p.MmapScalarField.Init(base.mgr)

	p.MmapScalarIndex = ParamItem{
		Key:          "queryNode.mmap.scalarIndex",
		Version:      "2.4.7",
		DefaultValue: "false",
		Formatter: func(originValue string) string {
			if p.MmapEnabled.GetAsBool() {
				return "true"
			}
			return originValue
		},
		Doc:    "Enable mmap for loading scalar index",
		Export: true,
	}
	p.MmapScalarIndex.Init(base.mgr)

	p.MmapPopulate = ParamItem{
		Key:          "queryNode.mmap.populate",
		Version:      "2.6.9",
		DefaultValue: "true",
		Doc:          "MAP_POPULATE flag for mmap",
		Export:       false,
	}
	p.MmapPopulate.Init(base.mgr)

	p.MmapWriteback = ParamItem{
		Key:          "queryNode.mmap.writeback",
		Version:      "3.0.0",
		DefaultValue: "false",
		Doc:          "Call fdatasync when finishing each buffered mmap field data file. Each mmap writer reads this setting once when created.",
		Export:       false,
	}
	p.MmapWriteback.Init(base.mgr)

	p.MmapJSONStats = ParamItem{
		Key:          "queryNode.mmap.jsonShredding",
		Version:      "2.6.5",
		DefaultValue: "true",
		Doc:          "Enable mmap for loading json stats",
		FallbackKeys: []string{"queryNode.mmap.jsonStats"},
		Export:       true,
	}
	p.MmapJSONStats.Init(base.mgr)

	p.GrowingMmapEnabled = ParamItem{
		Key:          "queryNode.mmap.growingMmapEnabled",
		Version:      "2.4.6",
		DefaultValue: "false",
		FallbackKeys: []string{"queryNode.growingMmapEnabled"},
		Doc: `Enable memory mapping (mmap) to optimize the handling of growing raw data.
By activating this feature, the memory overhead associated with newly added or modified data will be significantly minimized.
However, this optimization may come at the cost of a slight decrease in query latency for the affected data segments.`,
		Export: true,
	}
	p.GrowingMmapEnabled.Init(base.mgr)

	p.FixedFileSizeForMmapManager = ParamItem{
		Key:          "queryNode.mmap.fixedFileSizeForMmapAlloc",
		Version:      "2.4.6",
		DefaultValue: "64",
		Doc:          "tmp file size for mmap chunk manager",
		Export:       true,
	}
	p.FixedFileSizeForMmapManager.Init(base.mgr)

	p.MaxMmapDiskPercentageForMmapManager = ParamItem{
		Key:          "queryNode.mmap.maxDiskUsagePercentageForMmapAlloc",
		Version:      "2.4.6",
		DefaultValue: "20",
		Doc:          "disk percentage used in mmap chunk manager",
		Export:       true,
	}
	p.MaxMmapDiskPercentageForMmapManager.Init(base.mgr)

	p.ReadAheadPolicy = ParamItem{
		Key:          "queryNode.cache.readAheadPolicy",
		Version:      "2.3.2",
		DefaultValue: "willneed",
		Doc:          "The read ahead policy of chunk cache, options: `normal, random, sequential, willneed, dontneed`",
		Export:       true,
	}
	p.ReadAheadPolicy.Init(base.mgr)

	// this is being deprecated, thus not exported
	p.ChunkCacheWarmingUp = ParamItem{
		Key:          "queryNode.cache.warmup",
		Version:      "2.3.6",
		DefaultValue: "disable",
		Export:       false,
	}
	p.ChunkCacheWarmingUp.Init(base.mgr)

	p.MaxGpuReadConcurrency = ParamItem{
		Key:          "queryNode.scheduler.maxGpuReadConcurrency",
		Version:      "2.0.0",
		DefaultValue: "6",
	}
	p.MaxGpuReadConcurrency.Init(base.mgr)

	p.MaxUnsolvedQueueSize = ParamItem{
		Key:          "queryNode.scheduler.unsolvedQueueSize",
		Version:      "2.0.0",
		DefaultValue: "1024",
		Doc:          "Maximum pending legacy requests or concurrent Phase 2 QueryView RPCs per worker. Nonpositive disables the limit.",
		Export:       true,
	}
	p.MaxUnsolvedQueueSize.Init(base.mgr)

	p.MaxQueueWaitRatio = ParamItem{
		Key:          "queryNode.scheduler.maxQueueWaitRatio",
		Version:      "3.0.0",
		DefaultValue: "0.15",
		Doc: `Share of the remaining RPC deadline allocated to initial QueryView queueing.
A sustained wait above half this budget rejects new submissions. The first primary claim ends the budget.
A nonpositive ratio disables both queue wait checks. RPC deadlines and capacity limits still apply.`,
		Export: true,
	}
	p.MaxQueueWaitRatio.Init(base.mgr)

	p.MaxQueueWait = ParamItem{
		Key:          "queryNode.scheduler.maxQueueWait",
		Version:      "3.0.0",
		DefaultValue: "1s",
		Doc:          "The longest a read task may wait in the queue when maxQueueWaitRatio is positive, whatever its deadline, and what a task without a deadline may wait. It supports duration strings such as 500ms and 1s. A bare number is interpreted as milliseconds.",
		Formatter:    formatDurationWithMillisecondFallback,
		Export:       true,
	}
	p.MaxQueueWait.Init(base.mgr)

	p.QueueWaitSustainWindow = ParamItem{
		Key:          "queryNode.scheduler.queueWaitSustainWindow",
		Version:      "3.1.0",
		DefaultValue: "100ms",
		Doc:          "Window for the minimum time to first dispatch per resource class. Zero checks only the current queue head. Bare numbers are milliseconds.",
		Formatter:    formatDurationWithMillisecondFallback,
		Export:       true,
	}
	p.QueueWaitSustainWindow.Init(base.mgr)

	p.MaxGroupNQ = ParamItem{
		Key:          "queryNode.grouping.maxNQ",
		Version:      "2.0.0",
		DefaultValue: "64",
		Export:       true,
	}
	p.MaxGroupNQ.Init(base.mgr)

	p.NQMergeRatio = ParamItem{
		Key:          "queryNode.grouping.nqMergeRatio",
		Version:      "2.6.17",
		DefaultValue: "16.0",
		Doc:          "Maximum ratio between merged total NQ and the smaller task NQ when grouping query node read tasks.",
		Export:       true,
	}
	p.NQMergeRatio.Init(base.mgr)

	p.MaxDeadlineMergeGap = ParamItem{
		Key:          "queryNode.grouping.maxDeadlineMergeGap",
		Version:      "2.6.17",
		DefaultValue: "50ms",
		Doc:          "Maximum allowed gap between task context deadlines when grouping query node read tasks. Tasks with only one deadline cannot be grouped. Set a negative duration to disable this check.",
		Formatter:    formatDurationWithMillisecondFallback,
		Export:       true,
	}
	p.MaxDeadlineMergeGap.Init(base.mgr)

	p.TopKMergeRatio = ParamItem{
		Key:          "queryNode.grouping.topKMergeRatio",
		Version:      "2.0.0",
		DefaultValue: "20.0",
		Export:       true,
	}
	p.TopKMergeRatio.Init(base.mgr)

	p.EnableResultZeroCopy = ParamItem{
		Key:          "queryNode.search.enableResultZeroCopy",
		Version:      "2.6.14",
		DefaultValue: "false",
		Doc:          "When true, delegator passes reduced SearchResultData directly instead of re-marshaling to SlicedBlob. Toggle at runtime for instant fallback.",
		Export:       true,
	}
	p.EnableResultZeroCopy.Init(base.mgr)

	p.CPURatio = ParamItem{
		Key:          "queryNode.scheduler.cpuRatio",
		Version:      "2.0.0",
		DefaultValue: "10",
		Doc:          "ratio used to estimate read task cpu usage.",
		Export:       true,
	}
	p.CPURatio.Init(base.mgr)

	p.IndexOffsetCacheEnabled = ParamItem{
		Key:          "queryNode.indexOffsetCacheEnabled",
		Version:      "2.5.0",
		DefaultValue: "false",
		Doc: "enable index offset cache for some scalar indexes, now is just for bitmap index," +
			" enable this param can improve performance for retrieving raw data from index",
		Export: true,
	}
	p.IndexOffsetCacheEnabled.Init(base.mgr)

	p.PreferFieldDataWhenIndexHasRawData = ParamItem{
		Key:          "queryNode.preferFieldDataWhenIndexHasRawData",
		Version:      "3.0.0",
		DefaultValue: "false",
		Doc: "when true, sealed retrieve prefers field data in columns over index raw data when both are available. " +
			"Note: enabling this keeps both the raw field data and the index resident in memory, " +
			"roughly doubling the memory footprint for fields whose index normally supplies raw data.",
		Export: false,
	}
	p.PreferFieldDataWhenIndexHasRawData.Init(base.mgr)

	p.DiskCapacityLimit = ParamItem{
		Key:     "LOCAL_STORAGE_SIZE",
		Version: "2.2.0",
		Formatter: func(v string) string {
			if len(v) == 0 {
				if p.skipDiskCapacityProbe {
					return ""
				}
				// use local storage path to check correct device
				localStoragePath := storage.startupPath()
				if _, err := os.Stat(localStoragePath); os.IsNotExist(err) {
					if err := os.MkdirAll(localStoragePath, os.ModePerm); err != nil {
						mlog.Fatal(context.TODO(), "failed to mkdir", mlog.String("localStoragePath", localStoragePath), mlog.Err(err))
					}
				}
				diskUsage, err := disk.Usage(localStoragePath)
				if err != nil {
					mlog.Fatal(context.TODO(), "failed to get disk usage", mlog.String("localStoragePath", localStoragePath), mlog.Err(err))
				}
				return strconv.FormatUint(diskUsage.Total, 10)
			}
			diskSize := getAsInt64(v)
			return strconv.FormatInt(diskSize*1024*1024*1024, 10)
		},
	}
	p.DiskCapacityLimit.Init(base.mgr)

	p.MaxDiskUsagePercentage = ParamItem{
		Key:          "queryNode.maxDiskUsagePercentage",
		Version:      "2.2.0",
		DefaultValue: "95",
		PanicIfEmpty: true,
		Formatter: func(v string) string {
			return fmt.Sprintf("%f", getAsFloat(v)/100)
		},
		Doc:    "Maximum disk usage as a percentage of the effective local-storage disk capacity.",
		Export: true,
	}
	p.MaxDiskUsagePercentage.Init(base.mgr)

	p.DiskCacheCapacityLimit = ParamItem{
		Key:     "queryNode.diskCacheCapacityLimit",
		Version: "2.4.1",
		Formatter: func(v string) string {
			if len(v) == 0 {
				return strconv.FormatInt(int64(float64(p.DiskCapacityLimit.GetAsInt64())*p.MaxDiskUsagePercentage.GetAsFloat()), 10)
			}
			return v
		},
	}
	p.DiskCacheCapacityLimit.Init(base.mgr)

	p.MaxTimestampLag = ParamItem{
		Key:          "queryNode.scheduler.maxTimestampLag",
		Version:      "2.2.3",
		DefaultValue: "86400",
		Export:       true,
	}
	p.MaxTimestampLag.Init(base.mgr)

	p.DowngradeTsafe = ParamItem{
		Key:          "queryNode.downgradeTsafe",
		Version:      "2.5.17",
		Doc:          "ops maintenance switch for downgrade tsafe in case of mq failure",
		DefaultValue: "false",
		Export:       false,
	}
	p.DowngradeTsafe.Init(base.mgr)

	p.WaitTsafeStallTimeout = ParamItem{
		Key:          "queryNode.waitTsafeStallTimeout",
		Version:      "2.6.15",
		Doc:          "If tSafe does not advance within this duration during waitTSafe, the delegator returns an error to allow proxy failover to another replica",
		DefaultValue: "3s",
		Export:       false,
	}
	p.WaitTsafeStallTimeout.Init(base.mgr)

	p.CatchUpStreamingDataTsLag = ParamItem{
		Key:          "queryNode.delegator.catchUpStreamingDataTsLag",
		Version:      "2.6.8",
		DefaultValue: "1s",
		Doc:          "Tolerable lag for delegator to be considered caught up with streaming data",
	}
	p.CatchUpStreamingDataTsLag.Init(base.mgr)

	p.GracefulStopTimeout = ParamItem{
		Key:          "queryNode.gracefulStopTimeout",
		Version:      "2.2.1",
		FallbackKeys: []string{"common.gracefulStopTimeout"},
	}
	p.GracefulStopTimeout.Init(base.mgr)

	p.MigrateDataTimeout = ParamItem{
		Key:          "queryNode.migrateDataTimeout",
		Version:      "3.0.5",
		FallbackKeys: []string{"queryNode.standaloneMigrateDataTimeout"},
		DefaultValue: "10s",
		Doc:          "Duration string (e.g. 10s, 3m). After this duration, a stopping query node stops waiting for data migration if no other active query node is available.",
		Export:       true,
	}
	p.MigrateDataTimeout.Init(base.mgr)

	p.MaxSegmentDeleteBuffer = ParamItem{
		Key:          "queryNode.maxSegmentDeleteBuffer",
		Version:      "2.3.0",
		DefaultValue: "10000000",
	}
	p.MaxSegmentDeleteBuffer.Init(base.mgr)

	p.DeleteBufferBlockSize = ParamItem{
		Key:          "queryNode.deleteBufferBlockSize",
		Version:      "2.3.5",
		Doc:          "delegator delete buffer block size when using list delete buffer",
		DefaultValue: "1048576", // 1MB
	}
	p.DeleteBufferBlockSize.Init(base.mgr)

	p.LevelZeroForwardPolicy = ParamItem{
		Key:          "queryNode.levelZeroForwardPolicy",
		Version:      "2.4.12",
		Doc:          "delegator level zero deletion forward policy, possible option[\"FilterByBF\", \"RemoteLoad\"]",
		DefaultValue: "FilterByBF",
		Export:       true,
	}
	p.LevelZeroForwardPolicy.Init(base.mgr)

	p.StreamingDeltaForwardPolicy = ParamItem{
		Key:          "queryNode.streamingDeltaForwardPolicy",
		Version:      "2.4.12",
		Doc:          "delegator streaming deletion forward policy, possible option[\"FilterByBF\", \"Direct\"]",
		DefaultValue: "FilterByBF",
		Export:       true,
	}
	p.StreamingDeltaForwardPolicy.Init(base.mgr)

	p.ForwardBatchSize = ParamItem{
		Key:          "queryNode.forwardBatchSize",
		Version:      "2.5.7",
		Doc:          "the batch size delegator uses for forwarding stream delete in loading procedure",
		DefaultValue: "4194304", // 4MB
		Export:       true,
	}
	p.ForwardBatchSize.Init(base.mgr)

	p.DelegatorPostLoadConcurrencyFactor = ParamItem{
		Key:          "queryNode.delegatorPostLoadConcurrencyFactor",
		Version:      "2.6.16",
		Doc:          "delegator post-load concurrency factor after worker LoadSegments returns. Concurrency is hardware.GetCPUNum * factor",
		DefaultValue: "1",
		Formatter: func(v string) string {
			factor := getAsInt(v)
			if factor < 1 {
				factor = 1
			}
			concurrency := hardware.GetCPUNum() * factor
			return strconv.FormatInt(int64(concurrency), 10)
		},
		Export: true,
	}
	p.DelegatorPostLoadConcurrencyFactor.Init(base.mgr)

	p.DeltaDataExpansionRate = ParamItem{
		Key:          "querynode.deltaDataExpansionRate",
		Version:      "2.4.0",
		DefaultValue: "50",
		Doc:          "the expansion rate for deltalog physical size to actual memory usage",
	}
	p.DeltaDataExpansionRate.Init(base.mgr)

	p.JSONKeyStatsExpansionFactor = ParamItem{
		Key:          "querynode.JSONKeyStatsExpansionFactor",
		Version:      "2.6.7",
		DefaultValue: "1.0",
		Doc:          "the expansion factor for json key stats memory size estimation",
	}
	p.JSONKeyStatsExpansionFactor.Init(base.mgr)

	p.TextIndexExpansionFactor = ParamItem{
		Key:          "querynode.textIndexExpansionFactor",
		Version:      "2.6.8",
		DefaultValue: "1.0",
		Doc:          "the expansion factor for text match index memory size estimation during segment loading",
	}
	p.TextIndexExpansionFactor.Init(base.mgr)

	p.DiskSizeFetchInterval = ParamItem{
		Key:          "querynode.diskSizeFetchInterval",
		Version:      "2.5.0",
		DefaultValue: "60",
		Doc:          "The time interval in seconds for retrieving disk usage.",
	}
	p.DiskSizeFetchInterval.Init(base.mgr)

	// schedule read task policy.
	p.SchedulePolicyName = ParamItem{
		Key:          "queryNode.scheduler.scheduleReadPolicy.name",
		Version:      "2.3.0",
		DefaultValue: "fifo",
		Doc: `Legacy policy. QueryView on QueryNode and StreamingNode dispatches ready work in handle admission order.
fifo: A FIFO queue support the schedule.
user-task-polling:
	The user's tasks will be polled one by one and scheduled.
	Scheduling is fair on task granularity.
	The policy is based on the username for authentication.
	And an empty username is considered the same user.
	When there are no multi-users, the policy decay into FIFO.`,
		Export: true,
	}
	p.SchedulePolicyName.Init(base.mgr)
	p.SchedulePolicyTaskQueueExpire = ParamItem{
		Key:          "queryNode.scheduler.scheduleReadPolicy.taskQueueExpire",
		Version:      "2.3.0",
		DefaultValue: "60",
		Doc:          "Control how long (many seconds) that queue retains since queue is empty",
		Export:       true,
	}
	p.SchedulePolicyTaskQueueExpire.Init(base.mgr)
	p.SchedulePolicyTaskDeadlineAdvance = ParamItem{
		Key:          "queryNode.scheduler.scheduleReadPolicy.taskDeadlineAdvance",
		Version:      "2.6.17",
		DefaultValue: "50ms",
		Doc:          "Advance duration for cleaning queued query node read tasks before their context deadline. It supports duration strings such as 50ms and 1s. A bare number is interpreted as milliseconds for compatibility.",
		Formatter:    formatDurationWithMillisecondFallback,
		Export:       true,
	}
	p.SchedulePolicyTaskDeadlineAdvance.Init(base.mgr)
	p.SchedulePolicyTaskCleanupInterval = ParamItem{
		Key:          "queryNode.scheduler.scheduleReadPolicy.taskCleanupInterval",
		Version:      "3.1.0",
		DefaultValue: "1ms",
		Doc:          "Minimum interval between two scans for expired queued query node read tasks when the queue is full. It supports duration strings such as 1ms and 500us. A bare number is interpreted as milliseconds for compatibility. Set 0 to scan on every incoming request.",
		Formatter:    formatDurationWithMillisecondFallback,
		Export:       true,
	}
	p.SchedulePolicyTaskCleanupInterval.Init(base.mgr)
	p.SchedulePolicyEnableCrossUserGrouping = ParamItem{
		Key:          "queryNode.scheduler.scheduleReadPolicy.enableCrossUserGrouping",
		Version:      "2.3.0",
		DefaultValue: "false",
		Doc:          "Enable Cross user grouping when using user-task-polling policy. (Disable it if user's task can not merge each other)",
		Export:       true,
	}
	p.SchedulePolicyEnableCrossUserGrouping.Init(base.mgr)
	p.SchedulePolicyMaxPendingTaskPerUser = ParamItem{
		Key:          "queryNode.scheduler.scheduleReadPolicy.maxPendingTaskPerUser",
		Version:      "2.3.0",
		DefaultValue: "1024",
		Doc:          "Max pending task per user in scheduler",
		Export:       true,
	}
	p.SchedulePolicyMaxPendingTaskPerUser.Init(base.mgr)

	// TODO: Check the combined Go and native worker counts against the node's thread budget.
	p.initPoolParams(base)

	p.LoadMaxInflightRatio = ParamItem{
		Key:          "queryNode.load.scheduler.maxInflightRatio",
		Version:      "3.1.0",
		DefaultValue: "0",
		Export:       true,
		Doc:          "Maximum added loading volume across pending cache reservations and executing loads, as a ratio of QueryNode memory capacity (0.2 for 20%, 2.0 for 200%). Includes mmap disk volume but excludes temporary overhead. The default of 0 disables the byte limit while retaining accounting and resource checks. With a positive limit, an oversized request can run only when idle. Changes do not cancel executing tasks. Invalid values use 0.",
		Formatter: func(value string) string {
			if ratio, err := strconv.ParseFloat(value, 64); err != nil || ratio < 0 || math.IsNaN(ratio) || math.IsInf(ratio, 0) {
				return p.LoadMaxInflightRatio.DefaultValue
			}
			return value
		},
	}
	p.LoadMaxInflightRatio.Init(base.mgr)

	p.LoadMaxPendingPlans = ParamItem{
		Key:          "queryNode.load.scheduler.maxPendingPlans",
		Version:      "3.1.0",
		DefaultValue: "-1",
		Export:       true,
		Doc:          "Maximum pending physical load plans per QueryNode (-1 for unlimited, or 1 to 65536). Counts metadata fetch, preparation, queued plans and admission until execution starts or cancellation cleanup finishes. Changes apply to new requests without canceling existing plans. Invalid values use -1.",
		Formatter: func(value string) string {
			count, err := strconv.Atoi(value)
			if err != nil || count < -1 || count == 0 || count > 65536 {
				return "-1"
			}
			return value
		},
	}
	p.LoadMaxPendingPlans.Init(base.mgr)

	p.LoadTransientBudgetBytes = ParamItem{
		Key:          "queryNode.segcore.load.admission.transientBudgetBytes",
		Version:      "3.1.0",
		DefaultValue: strconv.FormatInt(DefaultLoadTransientBudgetBytes, 10),
		Doc: `QueryNode transient memory budget in bytes shared by supported ` +
			`field-data and index loaders. It gates ` +
			`in-flight transient data across concurrent load tasks. Lower ` +
			`values reduce peak transient memory at the cost of load throughput. ` +
			`Oversized requests are still allowed to proceed exclusively to ` +
			`guarantee progress. When unset, defaults to 2 GiB with ` +
			`queryNode.segcore.load.asyncReadEnabled enabled, otherwise 0. ` +
			`Explicit values apply regardless of that switch; 0 disables the limit.`,
		Export: false,
		Formatter: func(v string) string {
			parsed, err := strconv.ParseInt(v, 10, 64)
			if err != nil || parsed < 0 {
				mlog.Warn(context.TODO(), "queryNode.segcore.load.admission.transientBudgetBytes must be non-negative, using default",
					mlog.String("configured", v))
				return strconv.FormatInt(DefaultLoadTransientBudgetBytes, 10)
			}
			return v
		},
	}
	p.LoadTransientBudgetBytes.Init(base.mgr)

	p.LoadAdmissionSlots = ParamItem{
		Key:          "queryNode.segcore.load.admission.slots",
		Version:      "3.1.0",
		DefaultValue: strconv.Itoa(DefaultLoadAdmissionSlotsPerCPU * hardware.GetCPUNum()),
		Doc: `QueryNode limit on admitted, unfinished work shared by supported ` +
			`field-data and index loaders. Each ` +
			`window, batch, or stream slice reserves one slot together with its ` +
			`transient bytes until its temporary data is released after consumption ` +
			`or finalization. When unset, defaults to 20 times the CPU count reported ` +
			`by Milvus at initialization with queryNode.segcore.load.asyncReadEnabled ` +
			`enabled, otherwise 0. Explicit values apply regardless of that switch; ` +
			`0 disables the slot limit. Async metadata operations also reserve one slot.`,
		Export: false,
		Formatter: func(v string) string {
			parsed, err := strconv.ParseInt(v, 10, 64)
			if err != nil || parsed < 0 {
				mlog.Warn(context.TODO(), "queryNode.segcore.load.admission.slots must be non-negative, using default",
					mlog.String("configured", v))
				return p.LoadAdmissionSlots.DefaultValue
			}
			return v
		},
	}
	p.LoadAdmissionSlots.Init(base.mgr)

	p.LoadFieldDataCellTargetSizeBytes = ParamItem{
		Key:          "queryNode.segcore.load.fieldData.cellTargetSizeBytes",
		Version:      "3.1.0",
		DefaultValue: "4194304", // 4 MiB
		Doc: `Target average byte size per field-data cell. Parquet row groups are ` +
			`greedily packed so that rgs_per_cell * avg_row_group_size ≈ this target. ` +
			`Each cell always contains at least one row group and cells never cross file ` +
			`boundaries. Tune larger for bigger batch IO (fewer cells) or smaller to get ` +
			`finer cache granularity. Default 4 MiB.`,
		Export: false,
		Formatter: func(v string) string {
			if getAsInt64(v) <= 0 {
				mlog.Warn(context.TODO(), "queryNode.segcore.load.fieldData.cellTargetSizeBytes must be positive, using default 4 MiB",
					mlog.String("configured", v))
				return "4194304"
			}
			return v
		},
	}
	p.LoadFieldDataCellTargetSizeBytes.Init(base.mgr)

	// Preserve the existing disk writer keys as fallbacks during migration.
	initWriter := func(item *ParamItem, key, legacy, value, doc string) {
		*item = ParamItem{
			Key:          localFileIOPrefix + key,
			FallbackKeys: []string{"common.diskWrite" + legacy},
			Version:      "2.6.0",
			DefaultValue: value,
			Doc:          doc,
			Export:       false,
		}
		item.Init(base.mgr)
	}
	initWriter(&p.DiskWriteMode, "writeMode", "Mode", "buffered", "Local file write mode (buffered or direct).")
	initWriter(&p.DiskWriteBufferSizeKb, "writeBufferSizeKb", "BufferSizeKb", "64",
		"Per-writer buffer in KiB for buffered and direct writes at all priorities. Clamped to [4, 65536] and rounded up to a multiple of 4 KiB.")
	initLimit := func(item *ParamItem, key, value, doc string) {
		initWriter(item, "rateLimiter."+key, "RateLimiter."+key, value, doc)
	}
	initLimit(&p.DiskWriteRateLimiterRefillPeriodUs, "refillPeriodUs", "100000", "Refill period in microseconds.")
	initLimit(&p.DiskWriteRateLimiterAvgKBps, "avgKBps", "262144", "Average write rate in KiB/s.")
	initLimit(&p.DiskWriteRateLimiterMaxBurstKBps, "maxBurstKBps", "524288", "Burst write rate in KiB/s.")
	const ratioDoc = "Integer bandwidth multiplier for this priority. Non-positive values disable limiting."
	initLimit(&p.DiskWriteRateLimiterHighPriorityRatio, "highPriorityRatio", "-1", ratioDoc)
	initLimit(&p.DiskWriteRateLimiterMiddlePriorityRatio, "middlePriorityRatio", "-1", ratioDoc)
	initLimit(&p.DiskWriteRateLimiterLowPriorityRatio, "lowPriorityRatio", "-1", ratioDoc)

	p.LoadAsyncReadEnabled = ParamItem{
		Key:          "queryNode.segcore.load.asyncReadEnabled",
		Version:      "3.1.0",
		DefaultValue: "true",
		Doc:          "Enable asynchronous storage reads for supported field data and index loaders. Change this setting by restarting QueryNode; existing translators retain their mode.",
		Export:       false,
	}
	p.LoadAsyncReadEnabled.Init(base.mgr)

	p.LoadSequenceQueueEnabled = ParamItem{
		Key:          "queryNode.segcore.load.useSequenceQueue",
		Version:      "3.0.1",
		DefaultValue: "true",
		Doc:          "Use weighted sequence CPU queues for ASYNC_LOAD, MIDDLE and LocalFileIOPool. False uses Folly default queues (two priorities for ASYNC_LOAD/LocalFileIOPool, FIFO for MIDDLE). Admission scheduling is unchanged. Restart required.",
		Export:       false,
	}
	p.LoadSequenceQueueEnabled.Init(base.mgr)

	p.LoadSchedulingWeights = ParamItem{
		Key:          "queryNode.segcore.load.schedulingWeights",
		FallbackKeys: []string{"queryNode.segcore.storageV2.asyncLoadSchedulingWeights"},
		Version:      "3.0.1",
		DefaultValue: "32,8,1",
		Doc:          "CPU task-count and admission request-count weights in URGENT,HIGH,LOW order. Three positive int32 values; dynamically applied to existing pools and admission.",
		Export:       false,
		Formatter: func(v string) string {
			parts := strings.Split(v, ",")
			valid := len(parts) == 3
			for i, part := range parts {
				parts[i] = strings.TrimSpace(part)
				n, err := strconv.ParseInt(parts[i], 10, 32)
				if err != nil || n <= 0 {
					valid = false
				}
			}
			if !valid {
				mlog.Warn(context.TODO(), "Invalid async load scheduling weights, using 32,8,1", mlog.String("configured", v))
				return "32,8,1"
			}
			return strings.Join(parts, ",")
		},
	}
	p.LoadSchedulingWeights.Init(base.mgr)

	p.LoadFieldDataReadWindowSizeBytes = ParamItem{
		Key:          "queryNode.segcore.load.fieldData.readWindowSizeBytes",
		Version:      "3.1.0",
		DefaultValue: strconv.Itoa(DefaultLoadFieldDataReadWindowSizeBytes),
		Doc: `Target estimated loaded-byte threshold for one Storage V3 field-data async read window. ` +
			`Each window contains at least one cell, so an oversized cell may exceed the threshold. ` +
			`The value must be positive. Default 16 MiB.`,
		Export: false,
		Formatter: func(v string) string {
			parsed, err := strconv.ParseInt(v, 10, 64)
			if err != nil || parsed <= 0 {
				mlog.Warn(context.TODO(), "queryNode.segcore.load.fieldData.readWindowSizeBytes must be positive, using default 16 MiB",
					mlog.String("configured", v))
				return strconv.Itoa(DefaultLoadFieldDataReadWindowSizeBytes)
			}
			return v
		},
	}
	p.LoadFieldDataReadWindowSizeBytes.Init(base.mgr)

	p.EnableWorkerSQCostMetrics = ParamItem{
		Key:          "queryNode.enableWorkerSQCostMetrics",
		Version:      "2.3.0",
		DefaultValue: "false",
		Doc:          "whether use worker's cost to measure delegator's workload",
	}
	p.EnableWorkerSQCostMetrics.Init(base.mgr)

	p.ExprEvalBatchSize = ParamItem{
		Key:          "queryNode.segcore.exprEvalBatchSize",
		Version:      "2.3.4",
		DefaultValue: "8192",
		Doc:          "expr eval batch size for getnext interface",
	}
	p.ExprEvalBatchSize.Init(base.mgr)

	p.DeleteDumpBatchSize = ParamItem{
		Key:          "queryNode.segcore.deleteDumpBatchSize",
		Version:      "2.6.2",
		DefaultValue: "10000",
		Doc:          "Batch size for delete snapshot dump in segcore.",
		Export:       true,
	}
	p.DeleteDumpBatchSize.Init(base.mgr)

	p.EnableLatestDeleteSnapshotOptimization = ParamItem{
		Key:          "queryNode.segcore.enableLatestDeleteSnapshotOptimization",
		Version:      "2.6.11",
		DefaultValue: "true",
		Doc:          "Enable latest delete snapshot optimization for fast path query when query_timestamp >= max_delete_timestamp.",
		Export:       false,
	}
	p.EnableLatestDeleteSnapshotOptimization.Init(base.mgr)

	// expr cache
	p.ExprResCacheEnabled = ParamItem{
		Key:          "queryNode.exprCache.enabled",
		FallbackKeys: []string{"enable_expr_cache"},
		Version:      "3.0.0",
		DefaultValue: "true",
		Doc:          "enable expression result cache",
	}
	p.ExprResCacheEnabled.Init(base.mgr)

	for _, item := range []struct {
		param *ParamItem
		name  string
		value string
		doc   string
	}{
		{&p.ExprResCacheSingleFlightEnabled, "enabled", "false", "Coalesce concurrent sealed full-row expression cache misses; requires exprCache.enabled"},
		{&p.ExprResCacheSingleFlightMaxWaitMs, "maxWaitMs", "1000", "Maximum synchronous single-flight wait in milliseconds (1-60000); timeout falls back to computation"},
		{&p.ExprResCacheSingleFlightMaxFlights, "maxFlights", "1024", "Maximum live single-flight records, including detached records held by readers"},
		{&p.ExprResCacheSingleFlightMaxWaiters, "maxWaiters", "64", "Maximum concurrent single-flight followers per process; tune below the available query worker capacity"},
		{&p.ExprResCacheSingleFlightMaxWaitersPerKey, "maxWaitersPerKey", "8", "Maximum concurrent single-flight followers per expression snapshot"},
	} {
		*item.param = ParamItem{
			Key:          "queryNode.exprCache.singleFlight." + item.name,
			Version:      "3.0.0",
			DefaultValue: item.value,
			Doc:          item.doc,
			Export:       true,
		}
		item.param.Init(base.mgr)
	}

	p.ExprResCacheMode = ParamItem{
		Key:          "queryNode.exprCache.mode",
		Version:      "3.0.0",
		DefaultValue: "disk",
		Doc:          "cache mode: 'disk' or 'memory' (sealed segments only)",
		Export:       true,
	}
	p.ExprResCacheMode.Init(base.mgr)

	p.ExprResCacheMinEvalDurationUs = ParamItem{
		Key:          "queryNode.exprCache.minEvalDurationUs",
		FallbackKeys: []string{"queryNode.exprCache.memory.minEvalDurationUs", "queryNode.exprCache.disk.minEvalDurationUs"},
		Version:      "3.0.0",
		DefaultValue: "1000",
		Doc:          "global latency filter: skip expressions that eval faster than this (0=disabled)",
		Export:       true,
	}
	p.ExprResCacheMinEvalDurationUs.Init(base.mgr)

	p.ExprResCacheMaterializationMaxBytes = ParamItem{
		Key:          "queryNode.exprCache.materialization.maxBytes",
		Version:      "3.0.0",
		DefaultValue: "268435456",
		Doc:          "max transient heap memory for full expression-cache bitmap materializations in memory and disk modes (default 256MB). When the budget is exhausted, queries still run: the affected results are computed without a materialized (cached) bitmap.",
		Export:       true,
	}
	p.ExprResCacheMaterializationMaxBytes.Init(base.mgr)

	p.ExprResCacheMemMaxBytes = ParamItem{
		Key:          "queryNode.exprCache.memory.maxBytes",
		FallbackKeys: []string{"queryNode.exprCache.maxTotalSizeBytes"},
		Version:      "3.0.0",
		DefaultValue: "268435456",
		Doc:          "max memory for expression cache in memory mode (default 256MB)",
		Export:       true,
	}
	p.ExprResCacheMemMaxBytes.Init(base.mgr)

	p.ExprResCacheMemCompressionEnabled = ParamItem{
		Key:          "queryNode.exprCache.memory.compressionEnabled",
		FallbackKeys: []string{"queryNode.exprCache.compressionEnabled"},
		Version:      "3.0.0",
		DefaultValue: "true",
		Doc:          "enable Roaring/Raw adaptive compression in memory mode",
		Export:       true,
	}
	p.ExprResCacheMemCompressionEnabled.Init(base.mgr)

	p.ExprResCacheAdmissionThreshold = ParamItem{
		Key:          "queryNode.exprCache.admissionThreshold",
		Version:      "3.0.0",
		DefaultValue: "2",
		Doc:          "per-cache-key frequency admission for memory and disk mode: cache after N+ occurrences (1=no gating)",
		Export:       true,
	}
	p.ExprResCacheAdmissionThreshold.Init(base.mgr)

	p.ExprResCacheDiskMaxBytes = ParamItem{
		Key:          "queryNode.exprCache.disk.maxBytes",
		Version:      "3.0.0",
		DefaultValue: "10737418240",
		Doc:          "max total disk usage for expression cache in disk mode (default 10GB)",
		Export:       true,
	}
	p.ExprResCacheDiskMaxBytes.Init(base.mgr)

	p.ExprResCacheDiskMaxFileSizeBytes = ParamItem{
		Key:          "queryNode.exprCache.disk.maxFileSizeBytes",
		FallbackKeys: []string{"queryNode.exprCache.maxSegmentFileSizeBytes"},
		Version:      "3.0.0",
		DefaultValue: "268435456",
		Doc:          "max file size per sealed segment in disk mode (default 256MB)",
		Export:       true,
	}
	p.ExprResCacheDiskMaxFileSizeBytes.Init(base.mgr)

	p.CleanExcludeSegInterval = ParamItem{
		Key:          "queryCoord.cleanExcludeSegmentInterval",
		Version:      "2.4.0",
		DefaultValue: "60",
		Doc:          "the time duration of clean pipeline exclude segment which used for filter invalid data, in seconds",
		Export:       true,
	}
	p.CleanExcludeSegInterval.Init(base.mgr)

	p.MemoryIndexLoadPredictMemoryUsageFactor = ParamItem{
		Key:          "queryNode.memoryIndexLoadPredictMemoryUsageFactor",
		Version:      "2.3.8",
		DefaultValue: "2.5", // HNSW index needs more memory to load.
		Doc:          "memory usage prediction factor for memory index loaded",
	}
	p.MemoryIndexLoadPredictMemoryUsageFactor.Init(base.mgr)

	p.EnableSegmentPrune = ParamItem{
		Key:          "queryNode.enableSegmentPrune",
		Version:      "2.3.4",
		DefaultValue: "false",
		Doc:          "use partition stats to prune data in search/query on shard delegator",
		Export:       true,
	}
	p.EnableSegmentPrune.Init(base.mgr)
	p.EnableClusterIndexPrune = ParamItem{
		Key:          "queryNode.enableClusterIndexPrune",
		Version:      "3.1.0",
		DefaultValue: "true",
		Doc:          "use published Cluster Index snapshots to prune segments in search/query",
		Export:       true,
	}
	p.EnableClusterIndexPrune.Init(base.mgr)
	p.DefaultSegmentFilterRatio = ParamItem{
		Key:          "queryNode.defaultSegmentFilterRatio",
		Version:      "2.4.0",
		DefaultValue: "2",
		Doc:          "filter ratio used for pruning segments when searching",
	}
	p.DefaultSegmentFilterRatio.Init(base.mgr)
	p.UseStreamComputing = ParamItem{
		Key:          "queryNode.useStreamComputing",
		Version:      "2.4.0",
		DefaultValue: "false",
		Doc:          "use stream search mode when searching or querying",
	}
	p.UseStreamComputing.Init(base.mgr)

	p.QueryStreamBatchSize = ParamItem{
		Key:          "queryNode.queryStreamBatchSize",
		Version:      "2.4.1",
		DefaultValue: "4194304",
		Doc:          "return min batch size of stream query",
		Export:       true,
	}
	p.QueryStreamBatchSize.Init(base.mgr)

	p.QueryStreamMaxBatchSize = ParamItem{
		Key:          "queryNode.queryStreamMaxBatchSize",
		Version:      "2.4.10",
		DefaultValue: "134217728",
		Doc:          "return max batch size of stream query",
		Export:       true,
	}
	p.QueryStreamMaxBatchSize.Init(base.mgr)

	p.BloomFilterApplyParallelFactor = ParamItem{
		Key:          "queryNode.bloomFilterApplyParallelFactor",
		FallbackKeys: []string{"queryNode.bloomFilterApplyBatchSize"},
		Version:      "2.4.5",
		DefaultValue: "2",
		Doc:          "parallel factor when to apply pk to bloom filter, default to 2*CPU_CORE_NUM",
		Export:       true,
	}
	p.BloomFilterApplyParallelFactor.Init(base.mgr)

	p.EnableSegmentFilter = ParamItem{
		Key:          "queryNode.enableSegmentFilter",
		FallbackKeys: []string{"queryNode.enableSparseFilterInQuery"},
		Version:      "2.6.11",
		DefaultValue: "true",
		Doc:          "Enable delegator-side segment filtering using PK predicates (min/max + bloom filter).",
		Export:       true,
	}
	p.EnableSegmentFilter.Init(base.mgr)

	p.SkipGrowingSegmentBF = ParamItem{
		Key:          "queryNode.skipGrowingSegmentBF",
		Version:      "2.5",
		DefaultValue: "true",
		Doc:          "indicates whether skipping the creation, maintenance, or checking of Bloom Filters for growing segments",
	}
	p.SkipGrowingSegmentBF.Init(base.mgr)

	p.PartialResultRequiredDataRatio = ParamItem{
		Key:          "proxy.partialResultRequiredDataRatio",
		Version:      "2.6.0",
		DefaultValue: "1",
		Doc: `The minimum data ratio required to return a partial search result instead of failing. The default of
1 disables partial results: a search fails when the shard distribution is not fully serviceable.
Any value below 1, including 0, enables partial results. When this value is below 1, searches do not wait
for the latest streaming data to become visible and read at the current timestamp instead. Coverage is
checked against the loaded sealed-segment row count in two stages: shard admission requires the channel-wide
loaded ratio to reach this value, and when segment search subtasks fail or required sealed segments are
offline or still loading, a partial result is returned if the required segments, after partition filtering
and pruning, meet the ratio (evaluated per sub-request in hybrid search). A search over growing segments
only still fails even at 0. Despite the proxy. prefix, this parameter is defined in the QueryNode
configuration and read by QueryNodes; it is hot-updatable.`,
		Export: true,
	}
	p.PartialResultRequiredDataRatio.Init(base.mgr)

	p.InternalCollectionUseTakeForOutput = ParamItem{
		Key:          "queryNode.internalCollection.useTakeForOutput",
		Version:      "3.0.0",
		DefaultValue: "false",
		Doc:          `When true, use take() API to fetch output fields from internal storage instead of bulk_subscript`,
		Export:       false,
	}
	p.InternalCollectionUseTakeForOutput.Init(base.mgr)

	p.ExternalCollectionUseTakeForOutput = ParamItem{
		Key:          "queryNode.externalCollection.useTakeForOutput",
		Version:      "3.0.0",
		DefaultValue: "true",
		Doc:          `When true, use take() API to fetch output fields from external storage instead of bulk_subscript`,
		Export:       false,
	}
	p.ExternalCollectionUseTakeForOutput.Init(base.mgr)

	p.TakeForOutputResultCountLimit = ParamItem{
		Key:          "queryNode.takeForOutput.resultCountLimit",
		Version:      "3.0.0",
		DefaultValue: defaultTakeForOutputResultCountLimit,
		Doc:          `Maximum request-level output result count allowed to use take() for output fields. Set to 0 to disable the limit`,
		Export:       false,
		Formatter: func(v string) string {
			limit, err := strconv.ParseInt(v, 10, 64)
			if err != nil || limit < 0 {
				mlog.Warn(context.TODO(), "queryNode.takeForOutput.resultCountLimit must be non-negative, using default",
					mlog.String("configured", v),
					mlog.String("default", defaultTakeForOutputResultCountLimit))
				return defaultTakeForOutputResultCountLimit
			}
			return v
		},
	}
	p.TakeForOutputResultCountLimit.Init(base.mgr)

	p.ExternalCollectionSamplePerSegment = ParamItem{
		Key:          "queryNode.externalCollection.samplePerSegment",
		Version:      "3.0.0",
		DefaultValue: "false",
		Doc:          "When true, sample each segment for size estimation; when false, sample once per collection",
		Export:       false,
	}
	p.ExternalCollectionSamplePerSegment.Init(base.mgr)

	p.ExternalCollectionSampleRows = ParamItem{
		Key:          "queryNode.externalCollection.sampleRows",
		Version:      "3.0.0",
		DefaultValue: "100",
		Doc:          "Number of rows to read via Take API for sampling external segment size",
		Export:       false,
	}
	p.ExternalCollectionSampleRows.Init(base.mgr)

	p.StringJSONMemoryFactor = ParamItem{
		Key:          "queryNode.stringJSONMemoryFactor",
		Version:      "3.1.0",
		DefaultValue: "1",
		Doc:          "Memory multiplier for non-mmap column groups containing String, VarChar or JSON in regular collections. Applies to QueryCoord autoscaling and QueryNode loading. Set to 2 for the legacy estimate.",
		Export:       false,
	}
	p.StringJSONMemoryFactor.Init(base.mgr)

	p.ExternalCollectionRawDataFactor = ParamItem{
		Key:          "queryNode.externalCollection.rawDataFactor",
		Version:      "3.0.0",
		DefaultValue: "2.0",
		Doc:          "Peak memory amplification factor for external segment loading when tiered eviction is disabled. With tiered eviction enabled, the caching layer accounts for transient loading overhead.",
		Export:       false,
	}
	p.ExternalCollectionRawDataFactor.Init(base.mgr)
}

// /////////////////////////////////////////////////////////////////////////////
// --- datacoord ---
type dataCoordConfig struct {
	TalonPrewarmEnabled   ParamItem `refreshable:"false"`
	TalonPrewarmInterval  ParamItem `refreshable:"false"`
	TalonPrewarmBatchSize ParamItem `refreshable:"false"`

	// --- CHANNEL ---
	WatchTimeoutInterval         ParamItem `refreshable:"false"`
	LegacyVersionWithoutRPCWatch ParamItem `refreshable:"false"`
	ChannelBalanceSilentDuration ParamItem `refreshable:"true"`
	ChannelBalanceInterval       ParamItem `refreshable:"true"`
	ChannelCheckInterval         ParamItem `refreshable:"true"`
	ChannelOperationRPCTimeout   ParamItem `refreshable:"true"`

	// --- SEGMENTS ---
	SegmentMaxSize                 ParamItem `refreshable:"false"`
	DiskSegmentMaxSize             ParamItem `refreshable:"true"`
	SegmentMaxRows                 ParamItem `refreshable:"true"`
	SegmentSealProportion          ParamItem `refreshable:"false"`
	SegmentSealProportionJitter    ParamItem `refreshable:"true"`
	SegmentMaxLifetime             ParamItem `refreshable:"false"`
	SegmentMaxIdleTime             ParamItem `refreshable:"false"`
	SegmentMinSizeFromIdleToSealed ParamItem `refreshable:"false"`
	AutoUpgradeSegmentIndex        ParamItem `refreshable:"true"`
	ForceRebuildSegmentIndex       ParamItem `refreshable:"true"`
	TargetVecIndexVersion          ParamItem `refreshable:"true"`
	ForceRebuildScalarSegmentIndex ParamItem `refreshable:"true"`
	TargetScalarIndexVersion       ParamItem `refreshable:"true"`
	EnableArraySortIndex           ParamItem `refreshable:"true"`
	SegmentFlushInterval           ParamItem `refreshable:"true"`
	BlockingL0EntryNum             ParamItem `refreshable:"true"`
	BlockingL0SizeInMB             ParamItem `refreshable:"true"`
	DVForceAllIndexReady           ParamItem `refreshable:"true"`

	ManifestCommitConcurrency ParamItem `refreshable:"false"`

	// compaction
	EnableCompaction                       ParamItem `refreshable:"false"`
	EnableAutoCompaction                   ParamItem `refreshable:"true"`
	EnableTargetBasedCompaction            ParamItem `refreshable:"false"`
	TargetCompactionMaxEvents              ParamItem `refreshable:"true"`
	IndexBasedCompaction                   ParamItem `refreshable:"true"`
	CompactionTaskPrioritizer              ParamItem `refreshable:"true"`
	CompactionTaskQueueCapacity            ParamItem `refreshable:"false"`
	CompactionMaxTaskNum                   ParamItem `refreshable:"true"`
	CompactionPreAllocateIDExpansionFactor ParamItem `refreshable:"false"`

	CompactionRPCTimeout                       ParamItem `refreshable:"true"`
	CompactionMaxParallelTasks                 ParamItem `refreshable:"true"`
	CompactionWorkerParallelTasks              ParamItem `refreshable:"true"`
	CompactionMaxFullSegmentThreshold          ParamItem `refreshable:"true"`
	CompactionForceMergeDataNodeMemoryFactor   ParamItem `refreshable:"true"`
	CompactionForceMergeQueryNodeMemoryFactor  ParamItem `refreshable:"true"`
	MinSegmentToMerge                          ParamItem `refreshable:"true"`
	SegmentSmallProportion                     ParamItem `refreshable:"true"`
	SegmentCompactableProportion               ParamItem `refreshable:"true"`
	SegmentExpansionRate                       ParamItem `refreshable:"true"`
	CompactionTimeoutInSeconds                 ParamItem `refreshable:"true"` // deprecated
	CompactionDropToleranceInSeconds           ParamItem `refreshable:"true"`
	CompactionGCIntervalInSeconds              ParamItem `refreshable:"true"`
	CompactionCheckIntervalInSeconds           ParamItem `refreshable:"false"` // deprecated
	CompactionScheduleInterval                 ParamItem `refreshable:"false"`
	MixCompactionTriggerInterval               ParamItem `refreshable:"false"`
	L0CompactionTriggerInterval                ParamItem `refreshable:"false"`
	GlobalCompactionInterval                   ParamItem `refreshable:"false"`
	CompactionExpiryTolerance                  ParamItem `refreshable:"true"`
	BumpSchemaVersionCompactionEnabled         ParamItem `refreshable:"true"`
	BumpSchemaVersionCompactionTriggerInterval ParamItem `refreshable:"true"`

	SingleCompactionRatioThreshold    ParamItem `refreshable:"true"`
	SingleCompactionDeltaLogMaxSize   ParamItem `refreshable:"true"`
	SingleCompactionExpiredLogMaxSize ParamItem `refreshable:"true"`
	SingleCompactionDeltalogMaxNum    ParamItem `refreshable:"true"`

	StorageVersionCompactionEnabled                   ParamItem `refreshable:"true"`
	StorageFormatCompactionEnabled                    ParamItem `refreshable:"true"`
	StorageVersionCompactionRateLimitTokens           ParamItem `refreshable:"true"`
	StorageVersionCompactionRateLimitInterval         ParamItem `refreshable:"true"`
	StorageVersionCompactionSessionVersionRequirement ParamItem `refreshable:"true"`

	MaxFragmentsPerGroup ParamItem `refreshable:"true"`
	TwoTierCompaction    ParamItem `refreshable:"true"`
	SyncSegmentsInterval ParamItem `refreshable:"false"`

	// Index related configuration
	IndexMemSizeEstimateMultiplier      ParamItem `refreshable:"true"`
	IndexStorePathVersion               ParamItem `refreshable:"true"`
	WriteSegmentIndexToManifest         ParamItem `refreshable:"false"`
	SegmentIndexManifestLoadConcurrency ParamItem `refreshable:"false"`
	ManifestIndexBackfillEnabled        ParamItem `refreshable:"false"`
	ManifestIndexBackfillInterval       ParamItem `refreshable:"true"`
	ManifestIndexBackfillBatchSize      ParamItem `refreshable:"true"`
	ManifestIndexBackfillConcurrency    ParamItem `refreshable:"true"`
	HybridIndexLowCardinalityIndexType  ParamItem `refreshable:"true"`
	HybridIndexHighCardinalityIndexType ParamItem `refreshable:"true"`
	MultiScalarIndexEnable              ParamItem `refreshable:"true"`
	MultiScalarIndexMaxNumPerField      ParamItem `refreshable:"true"`

	// Deprecated: legacy Clustering Compaction (superseded by ClusterIndex* under dataCoord.clusterIndex.*)
	ClusteringCompactionEnable                 ParamItem `refreshable:"true"`
	ClusteringCompactionAutoEnable             ParamItem `refreshable:"true"`
	ClusteringCompactionTriggerInterval        ParamItem `refreshable:"true"`
	ClusteringCompactionMinInterval            ParamItem `refreshable:"true"`
	ClusteringCompactionMaxInterval            ParamItem `refreshable:"true"`
	ClusteringCompactionNewDataSizeThreshold   ParamItem `refreshable:"true"`
	ClusteringCompactionPreferSegmentSizeRatio ParamItem `refreshable:"true"`
	ClusteringCompactionMaxSegmentSizeRatio    ParamItem `refreshable:"true"`
	ClusteringCompactionMaxTrainSizeRatio      ParamItem `refreshable:"true"`
	ClusteringCompactionTimeoutInSeconds       ParamItem `refreshable:"true"` // deprecated
	ClusteringCompactionMaxCentroidsNum        ParamItem `refreshable:"true"`
	ClusteringCompactionMinCentroidsNum        ParamItem `refreshable:"true"`
	ClusteringCompactionMinClusterSizeRatio    ParamItem `refreshable:"true"`
	ClusteringCompactionMaxClusterSizeRatio    ParamItem `refreshable:"true"`
	ClusteringCompactionMaxClusterSize         ParamItem `refreshable:"true"`

	// Cluster Index (dataCoord.clusterIndex.*)
	ClusterIndexEnable                        ParamItem `refreshable:"true"`
	ClusterIndexAutoEnable                    ParamItem `refreshable:"true"`
	ClusterIndexInitDataSizeMultiplierLimit   ParamItem `refreshable:"true"`
	ClusterIndexClusterTrainSizeLimit         ParamItem `refreshable:"true"`
	ClusterIndexPreferSegmentSizeRatio        ParamItem `refreshable:"true"`
	ClusterIndexGroupSplitSizeMultiplier      ParamItem `refreshable:"true"`
	ClusterIndexGroupDeleteRatio              ParamItem `refreshable:"true"`
	ClusterIndexMaxActiveGroups               ParamItem `refreshable:"true"`
	ClusterIndexShuffleL1Ratio                ParamItem `refreshable:"true"`
	ClusterIndexShuffleL1MaxWait              ParamItem `refreshable:"true"`
	ClusterIndexShuffleL1MaxBatchSegments     ParamItem `refreshable:"true"`
	ClusterIndexShuffleCrossGroupThreshold    ParamItem `refreshable:"true"`
	ClusterIndexShuffleCrossClusterThreshold  ParamItem `refreshable:"true"`
	ClusterIndexShuffleL2BatchRatio           ParamItem `refreshable:"true"`
	ClusterIndexShuffleL2MaxInflightRatio     ParamItem `refreshable:"true"`
	ClusterIndexShuffleL2MaxBatchSegments     ParamItem `refreshable:"true"`
	ClusterIndexRefreshPatrolInterval         ParamItem `refreshable:"true"`
	ClusterIndexRefreshDeltaRatio             ParamItem `refreshable:"true"`
	ClusterIndexRefreshMinDeltaRows           ParamItem `refreshable:"true"`
	ClusterIndexMaxPendingDeltaFiles          ParamItem `refreshable:"true"`
	ClusterIndexSnapshotGCRetainVersions      ParamItem `refreshable:"true"`
	ClusterIndexSnapshotGCRetainDuration      ParamItem `refreshable:"true"`
	ClusterIndexMaxFragmentsPerGroup          ParamItem `refreshable:"true"`
	ClusterIndexCompactionMiddleSizeRatio     ParamItem `refreshable:"true"`
	ClusterIndexVectorClusterType             ParamItem `refreshable:"true"`
	ClusterIndexVectorTrainSampleRatio        ParamItem `refreshable:"true"`
	ClusterIndexVectorScalarSampleRows        ParamItem `refreshable:"true"`
	ClusterIndexVectorScalarSampleRatio       ParamItem `refreshable:"true"`
	ClusterIndexVectorScalarSampleMaxBytes    ParamItem `refreshable:"true"`
	ClusterIndexVectorScalarFallbackPassRatio ParamItem `refreshable:"true"`
	ClusterIndexVectorCentroidGrowthExponent  ParamItem `refreshable:"true"`
	ClusterIndexVectorMinCentroids            ParamItem `refreshable:"true"`
	ClusterIndexVectorMaxCentroids            ParamItem `refreshable:"true"`
	ClusterIndexVectorCentroidSplitRatio      ParamItem `refreshable:"true"`
	ClusterIndexVectorCentroidDeleteRatio     ParamItem `refreshable:"true"`
	ClusterIndexVectorEnableRouting           ParamItem `refreshable:"true"`
	ClusterIndexVectorHeadTopK                ParamItem `refreshable:"true"`
	ClusterIndexVectorIndexType               ParamItem `refreshable:"true"`

	ClusterIndexVectorIndexParams          ParamItem `refreshable:"true"`
	ClusterIndexVectorAnalyzeParams        ParamItem `refreshable:"true"`
	ClusterIndexVectorCompactionPlanParams ParamItem `refreshable:"true"`

	// LevelZero Segment
	LevelZeroCompactionTriggerMinSize        ParamItem `refreshable:"true"`
	LevelZeroCompactionTriggerMaxSize        ParamItem `refreshable:"true"`
	LevelZeroCompactionTriggerDeltalogMinNum ParamItem `refreshable:"true"`
	LevelZeroCompactionTriggerDeltalogMaxNum ParamItem `refreshable:"true"`
	LevelZeroCompactionForceSelectAll        ParamItem `refreshable:"true"`

	// Garbage Collection
	EnableGarbageCollection       ParamItem `refreshable:"false"`
	GCInterval                    ParamItem `refreshable:"false"`
	PKIndexGCInterval             ParamItem `refreshable:"false"`
	PKIndexGCGrace                ParamItem `refreshable:"false"`
	PKIndexManifestRetainVersions ParamItem `refreshable:"false"`
	PKIndexManifestRetainDuration ParamItem `refreshable:"false"`

	PKIndexCompactionL0Trigger             ParamItem `refreshable:"true"`
	PKIndexCompactionMinMergeRuns          ParamItem `refreshable:"true"`
	PKIndexCompactionSizeRatio             ParamItem `refreshable:"true"`
	PKIndexCompactionSpaceAmpRatio         ParamItem `refreshable:"true"`
	PKIndexCompactionMaxInputBytes         ParamItem `refreshable:"true"`
	PKIndexCompactionMaxInputTables        ParamItem `refreshable:"true"`
	PKIndexCompactionMaxConcurrent         ParamItem `refreshable:"true"`
	PKIndexCompactionTargetFileSize        ParamItem `refreshable:"true"`
	GCMissingTolerance                     ParamItem `refreshable:"false"`
	GCDropTolerance                        ParamItem `refreshable:"false"`
	GCRemoveConcurrent                     ParamItem `refreshable:"false"`
	GCScanIntervalInHour                   ParamItem `refreshable:"false"`
	GCSlowDownCPUUsageThreshold            ParamItem `refreshable:"false"`
	SnapshotInlineV3MetadataEnabled        ParamItem `refreshable:"true"`
	SnapshotEnableSmallSnapshotOptimize    ParamItem `refreshable:"true"`
	SnapshotSmallSnapshotMaxBytes          ParamItem `refreshable:"true"`
	SnapshotSmallSnapshotMaxTotalBytes     ParamItem `refreshable:"true"`
	SnapshotMaterializeOnDescribe          ParamItem `refreshable:"true"`
	SnapshotPendingTimeout                 ParamItem `refreshable:"true"`
	SnapshotRefIndexLoadInterval           ParamItem `refreshable:"true"`
	SnapshotRefIndexLoadTimeout            ParamItem `refreshable:"true"`
	SnapshotMaxCompactionProtectionSeconds ParamItem `refreshable:"true"`
	SnapshotRestorePinTTLSeconds           ParamItem `refreshable:"true"`
	SnapshotCrossBucketEndpointAllowlist   ParamItem `refreshable:"true"`
	SnapshotTaskSlotUsage                  ParamItem `refreshable:"true"`
	SnapshotExportCopyConcurrency          ParamItem `refreshable:"true"` // Deprecated: No longer used.
	SnapshotExportJobTimeout               ParamItem `refreshable:"true"`
	SnapshotExportJobRetention             ParamItem `refreshable:"true"`
	SnapshotExportMaxConcurrentJobs        ParamItem `refreshable:"true"`
	EnableActiveStandby                    ParamItem `refreshable:"false"`

	// LOB Garbage Collection
	GCLOBEnabled       ParamItem `refreshable:"false"`
	GCLOBSafetyWindow  ParamItem `refreshable:"true"`
	GCLOBCheckInterval ParamItem `refreshable:"true"`

	BindIndexNodeMode           ParamItem `refreshable:"false"`
	IndexNodeAddress            ParamItem `refreshable:"false"`
	WithCredential              ParamItem `refreshable:"false"`
	IndexNodeID                 ParamItem `refreshable:"false"`
	TaskScheduleInterval        ParamItem `refreshable:"false"`
	MaxInProgressIndexTasks     ParamItem `refreshable:"true"`
	TaskRetryBackoffInterval    ParamItem `refreshable:"true"`
	TaskRetryBackoffMaxInterval ParamItem `refreshable:"true"`
	TaskSlowThreshold           ParamItem `refreshable:"true"`

	MinSegmentNumRowsToEnableIndex ParamItem `refreshable:"true"`
	BrokerTimeout                  ParamItem `refreshable:"false"`

	// segment change staging
	SegmentChangeEnabled         ParamItem `refreshable:"true"`
	SegmentChangeCheckInterval   ParamItem `refreshable:"false"`
	SegmentChangeStagingTimeout  ParamItem `refreshable:"true"`
	SegmentChangeGroupMaxMembers ParamItem `refreshable:"true"`

	// auto balance channel on datanode
	AutoBalance                    ParamItem `refreshable:"true"`
	CheckAutoBalanceConfigInterval ParamItem `refreshable:"false"`

	// import
	FilesPerPreImportTask           ParamItem `refreshable:"true"`
	ImportTaskRetention             ParamItem `refreshable:"true"`
	MaxSizeInMBPerImportTask        ParamItem `refreshable:"true"`
	ImportScheduleInterval          ParamItem `refreshable:"true"`
	ImportCheckIntervalHigh         ParamItem `refreshable:"true"`
	ImportCheckIntervalLow          ParamItem `refreshable:"true"`
	MaxFilesPerImportReq            ParamItem `refreshable:"true"`
	MaxImportJobNum                 ParamItem `refreshable:"true"`
	WaitForIndex                    ParamItem `refreshable:"true"`
	ImportInReplicatingCluster      ParamItem `refreshable:"true"`
	EnableImportV3                  ParamItem `refreshable:"true"`
	EnableL0Import                  ParamItem `refreshable:"true"`
	ImportPreAllocIDExpansionFactor ParamItem `refreshable:"true"`
	ImportEnableIDRangeMsg          ParamItem `refreshable:"true"`
	ImportParquetFooterMaxSize      ParamItem `refreshable:"true"`
	ImportFileNumPerSlot            ParamItem `refreshable:"true"`
	ImportMemoryLimitPerSlot        ParamItem `refreshable:"true"`
	ImportFragmentSizeInMB          ParamItem `refreshable:"true"`
	FragmentMergeFanIn              ParamItem `refreshable:"true"`
	MaxSegmentsPerCopyTask          ParamItem `refreshable:"true"`
	CopySegmentCheckInterval        ParamItem `refreshable:"true"`
	CopySegmentTaskRetention        ParamItem `refreshable:"true"`
	CopySegmentJobTimeout           ParamItem `refreshable:"true"`

	ExternalCollectionCheckInterval    ParamItem `refreshable:"true"`
	ExternalCollectionJobTimeout       ParamItem `refreshable:"true"`
	ExternalCollectionJobRetention     ParamItem `refreshable:"true"`
	ExternalCollectionDropRatioWarn    ParamItem `refreshable:"true"` // warn if dropping more than this ratio of segments (0-1)
	ExternalCollectionPreAllocSegments ParamItem `refreshable:"true"`
	ExternalCollectionFilesPerTask     ParamItem `refreshable:"true"`
	RefreshWaitForIndex                ParamItem `refreshable:"true"`

	GracefulStopTimeout ParamItem `refreshable:"true"`

	ClusteringCompactionSlotUsage        ParamItem `refreshable:"true"`
	MixCompactionSlotUsage               ParamItem `refreshable:"true"`
	PKIndexCompactionSlotUsage           ParamItem `refreshable:"false"`
	L0DeleteCompactionSlotUsage          ParamItem `refreshable:"true"`
	BumpSchemaVersionCompactionSlotUsage ParamItem `refreshable:"true"`
	IndexTaskSlotUsage                   ParamItem `refreshable:"true"`
	ScalarIndexTaskSlotUsage             ParamItem `refreshable:"true"`
	StatsTaskSlotUsage                   ParamItem `refreshable:"true"`
	AnalyzeTaskSlotUsage                 ParamItem `refreshable:"true"`

	// Two-dimensional task pricing (dataCoord.taskResource.*). CPU in cores,
	// memory as a multiplier of the input size or an absolute size.
	TaskResourceVectorIndexCPU                  ParamItem `refreshable:"true"`
	TaskResourceScalarIndexCPU                  ParamItem `refreshable:"true"`
	TaskResourceAnalyzeCPU                      ParamItem `refreshable:"true"`
	TaskResourceClusteringCompactionCPU         ParamItem `refreshable:"true"`
	TaskResourceMixCompactionCPU                ParamItem `refreshable:"true"`
	TaskResourceL0CompactionCPU                 ParamItem `refreshable:"true"`
	TaskResourceStatsCPU                        ParamItem `refreshable:"true"`
	TaskResourceTextStatsCPU                    ParamItem `refreshable:"true"`
	TaskResourceJSONKeyStatsCPU                 ParamItem `refreshable:"true"`
	TaskResourceSortCPU                         ParamItem `refreshable:"true"`
	TaskResourcePreImportV2CPU                  ParamItem `refreshable:"true"`
	TaskResourceImportV2CPU                     ParamItem `refreshable:"true"`
	TaskResourcePreImportV3CPU                  ParamItem `refreshable:"true"`
	TaskResourcePreImportV3MetadataCPU          ParamItem `refreshable:"true"`
	TaskResourceReshardCPU                      ParamItem `refreshable:"true"`
	TaskResourceImportV3CPU                     ParamItem `refreshable:"true"`
	TaskResourceExternalRefreshCPU              ParamItem `refreshable:"true"`
	TaskResourceDefaultCPU                      ParamItem `refreshable:"true"`
	TaskResourceIndexMemoryFactor               ParamItem `refreshable:"true"`
	TaskResourceScalarIndexMemoryFactor         ParamItem `refreshable:"true"`
	TaskResourceFMIndexMemoryFactor             ParamItem `refreshable:"true"`
	TaskResourceStatsMemoryFactor               ParamItem `refreshable:"true"`
	TaskResourceTextStatsMemoryFactor           ParamItem `refreshable:"true"`
	TaskResourceJSONKeyStatsMemoryFactor        ParamItem `refreshable:"true"`
	TaskResourceSortMemoryFactor                ParamItem `refreshable:"true"`
	TaskResourceMergeSortMemoryFactor           ParamItem `refreshable:"true"`
	TaskResourceMergeSplitMemoryFactor          ParamItem `refreshable:"true"`
	TaskResourceBumpSchemaVersionMemoryFactor   ParamItem `refreshable:"true"`
	TaskResourceL0CompactionMemoryFactor        ParamItem `refreshable:"true"`
	TaskResourceScalarClusteringMemoryFactor    ParamItem `refreshable:"true"`
	TaskResourceVectorClusteringMemoryFactor    ParamItem `refreshable:"true"`
	TaskResourceAnalyzeMemoryFactor             ParamItem `refreshable:"true"`
	TaskResourcePreImportV2MemoryFactor         ParamItem `refreshable:"true"`
	TaskResourceImportV2MemoryFactor            ParamItem `refreshable:"true"`
	TaskResourcePreImportV3MemoryFactor         ParamItem `refreshable:"true"`
	TaskResourcePreImportV3MetadataMemoryFactor ParamItem `refreshable:"true"`
	TaskResourceReshardMemoryFactor             ParamItem `refreshable:"true"`
	TaskResourceImportV3MemoryFactor            ParamItem `refreshable:"true"`
	TaskResourceCopySegmentMemoryFactor         ParamItem `refreshable:"true"`
	TaskResourceExternalRefreshMemoryFactor     ParamItem `refreshable:"true"`
	TaskResourceMinTaskMemory                   ParamItem `refreshable:"true"`
	TaskResourceCopySegmentMemory               ParamItem `refreshable:"true"`
	TaskResourceExternalRefreshMemory           ParamItem `refreshable:"true"`

	EnableSortCompaction       ParamItem `refreshable:"true"` // deprecated: PK-lookup readiness is governed by SegmentPKReadyPolicy
	SegmentPKReadyPolicy       ParamItem `refreshable:"true"`
	TaskCheckInterval          ParamItem `refreshable:"true"`
	SortCompactionTriggerCount ParamItem `refreshable:"true"`
	IndexTaskPendingLimit      ParamItem `refreshable:"true"`
	StatsTaskPendingLimit      ParamItem `refreshable:"true"`
	// Deprecated: JSON stats tasks are throttled by StatsTaskPendingLimit.
	JSONStatsTriggerCount ParamItem `refreshable:"true"`
	// Deprecated: JSON stats tasks now run on TaskCheckInterval.
	JSONStatsTriggerInterval         ParamItem `refreshable:"true"`
	JSONStatsMaxShreddingColumns     ParamItem `refreshable:"true"`
	JSONStatsShreddingRatioThreshold ParamItem `refreshable:"true"`
	JSONStatsWriteBatchSize          ParamItem `refreshable:"true"`

	RequestTimeoutSeconds ParamItem `refreshable:"true"`
}

func (p *dataCoordConfig) init(base *BaseTable) {
	p.TalonPrewarmEnabled = ParamItem{
		Key:          "dataCoord.talonPrewarm.enabled",
		Version:      "3.0.1",
		DefaultValue: "false",
		Export:       false,
		Doc:          "Enable Talon prewarming, currently covering published manifests of all collections. Remote storage only. Requires a restart.",
	}
	p.TalonPrewarmEnabled.Init(base.mgr)
	p.TalonPrewarmInterval = ParamItem{
		Key:          "dataCoord.talonPrewarm.interval",
		Version:      "3.0.1",
		DefaultValue: "600",
		Export:       false,
		Doc:          "Seconds to wait after completing each Talon prewarm round. Valid range: [1, 86400]. Requires a restart.",
	}
	p.TalonPrewarmInterval.Init(base.mgr)
	p.TalonPrewarmBatchSize = ParamItem{
		Key:          "dataCoord.talonPrewarm.batchSize",
		Version:      "3.0.1",
		DefaultValue: "256",
		Export:       false,
		Doc:          "Maximum objects per Talon batch. Valid range: [1, 4096]. Requires a restart.",
	}
	p.TalonPrewarmBatchSize.Init(base.mgr)

	p.WatchTimeoutInterval = ParamItem{
		Key:          "dataCoord.channel.watchTimeoutInterval",
		Version:      "2.2.3",
		DefaultValue: "120",
		Doc:          "Timeout on watching channels (in seconds). Datanode tickler update watch progress will reset timeout timer.",
		Export:       true,
	}
	p.WatchTimeoutInterval.Init(base.mgr)

	p.LegacyVersionWithoutRPCWatch = ParamItem{
		Key:          "dataCoord.channel.legacyVersionWithoutRPCWatch",
		Version:      "2.4.1",
		DefaultValue: "2.4.1",
		Doc:          "Datanodes <= this version are considered as legacy nodes, which doesn't have rpc based watch(). This is only used during rolling upgrade where legacy nodes won't get new channels",
		Export:       true,
	}
	p.LegacyVersionWithoutRPCWatch.Init(base.mgr)

	p.ChannelBalanceSilentDuration = ParamItem{
		Key:          "dataCoord.channel.balanceSilentDuration",
		Version:      "2.2.3",
		DefaultValue: "300",
		Doc:          "The duration after which the channel manager start background channel balancing",
		Export:       true,
	}
	p.ChannelBalanceSilentDuration.Init(base.mgr)

	p.ChannelBalanceInterval = ParamItem{
		Key:          "dataCoord.channel.balanceInterval",
		Version:      "2.2.3",
		DefaultValue: "360",
		Doc:          "The interval with which the channel manager check dml channel balance status",
		Export:       true,
	}
	p.ChannelBalanceInterval.Init(base.mgr)

	p.ChannelCheckInterval = ParamItem{
		Key:          "dataCoord.channel.checkInterval",
		Version:      "2.4.0",
		DefaultValue: "1",
		Doc:          "The interval in seconds with which the channel manager advances channel states",
		Export:       true,
	}
	p.ChannelCheckInterval.Init(base.mgr)

	p.ChannelOperationRPCTimeout = ParamItem{
		Key:          "dataCoord.channel.notifyChannelOperationTimeout",
		Version:      "2.2.3",
		DefaultValue: "5",
		Doc:          "Timeout notifing channel operations (in seconds).",
		Export:       true,
	}
	p.ChannelOperationRPCTimeout.Init(base.mgr)

	p.SegmentMaxSize = ParamItem{
		Key:          "dataCoord.segment.maxSize",
		Version:      "2.0.0",
		DefaultValue: "1024",
		Doc:          "The maximum size of a segment, unit: MB. datacoord.segment.maxSize and datacoord.segment.sealProportion together determine if a segment can be sealed.",
		Export:       true,
	}
	p.SegmentMaxSize.Init(base.mgr)

	p.DiskSegmentMaxSize = ParamItem{
		Key:          "dataCoord.segment.diskSegmentMaxSize",
		Version:      "2.0.0",
		DefaultValue: "2048",
		Doc:          "Maximum size of a segment in MB for collection which has Disk index",
		Export:       true,
	}
	p.DiskSegmentMaxSize.Init(base.mgr)

	p.SegmentMaxRows = ParamItem{
		Key:          "dataCoord.segment.maxRows",
		Version:      "3.0.0",
		DefaultValue: "4000000",
		Doc: `The maximum number of rows in a segment, for every collection. Segments are sized in bytes (maxSize), but a
segment of maxSize bytes of narrow rows can hold tens of millions of rows, and per-segment work such as building a
scalar index or replaying deletes at load grows with the row count. A segment is therefore sealed, compacted and
imported at maxSize bytes or maxRows rows, whichever comes first. A collection is affected when maxRows of its rows
take less than its byte limit: rows narrower than 268 bytes with the default maxSize of 1024 MB, 537 bytes for a
collection that uses diskSegmentMaxSize. maxRows is an absolute number of rows and does not follow maxSize, so a
deployment that raises maxSize should raise maxRows in proportion to keep the same collections unaffected.
0 disables the row limit.`,
		Export: true,
	}
	p.SegmentMaxRows.Init(base.mgr)

	p.SegmentSealProportion = ParamItem{
		Key:          "dataCoord.segment.sealProportion",
		Version:      "2.0.0",
		DefaultValue: "0.12",
		Doc:          "The minimum proportion to datacoord.segment.maxSize to seal a segment. datacoord.segment.maxSize and datacoord.segment.sealProportion together determine if a segment can be sealed.",
		Export:       true,
	}
	p.SegmentSealProportion.Init(base.mgr)

	p.SegmentSealProportionJitter = ParamItem{
		Key:          "dataCoord.segment.sealProportionJitter",
		Version:      "2.4.6",
		DefaultValue: "0.1",
		Doc:          "segment seal proportion jitter ratio, default value 0.1(10%), if seal proportion is 12%, with jitter=0.1, the actuall applied ratio will be 10.8~12%",
		Export:       true,
	}
	p.SegmentSealProportionJitter.Init(base.mgr)

	p.SegmentMaxLifetime = ParamItem{
		Key:          "dataCoord.segment.maxLife",
		Version:      "2.0.0",
		DefaultValue: "86400",
		Doc:          "The max lifetime of segment in seconds, 24*60*60",
		Export:       true,
	}
	p.SegmentMaxLifetime.Init(base.mgr)

	p.SegmentMaxIdleTime = ParamItem{
		Key:          "dataCoord.segment.maxIdleTime",
		Version:      "2.0.0",
		DefaultValue: "600",
		Doc: `If a segment didn't accept dml records in ` + "maxIdleTime" + ` and the size of segment is greater than
` + "minSizeFromIdleToSealed" + `, Milvus will automatically seal it.
The max idle time of segment in seconds, 10*60.`,
		Export: true,
	}
	p.SegmentMaxIdleTime.Init(base.mgr)

	p.SegmentMinSizeFromIdleToSealed = ParamItem{
		Key:          "dataCoord.segment.minSizeFromIdleToSealed",
		Version:      "2.0.0",
		DefaultValue: "16.0",
		Doc:          "The min size in MB of segment which can be idle from sealed.",
		Export:       true,
	}
	p.SegmentMinSizeFromIdleToSealed.Init(base.mgr)

	p.BlockingL0EntryNum = ParamItem{
		Key:          "dataCoord.sealPolicy.channel.blockingL0EntryNum",
		Version:      "2.5.7",
		DefaultValue: "5000000",
		Doc: `If the total entry number of l0 logs of each shard
exceeds this threshold, the earliest growing segments will be sealed.`,
		Export: true,
	}
	p.BlockingL0EntryNum.Init(base.mgr)

	p.BlockingL0SizeInMB = ParamItem{
		Key:          "dataCoord.sealPolicy.channel.blockingL0SizeInMB",
		Version:      "2.5.7",
		DefaultValue: "64",
		Doc: `The size threshold in MB, if the total entry number of l0 logs of each shard
exceeds this threshold, the earliest growing segments will be sealed.`,
		Export: true,
	}
	p.BlockingL0SizeInMB.Init(base.mgr)

	p.DVForceAllIndexReady = ParamItem{
		Key:          "dataCoord.dataview.forceAllIndexReady",
		Version:      "2.6.2",
		DefaultValue: "true",
		Doc: `Whether to wait for all indexes on a segment to be ready before the segment appears in the indexed data view.
When true, both the vector and the scalar indexes of a segment must finish building before it enters the
indexed data view. When false, only the indexes on vector fields are required. Even when true, a segment
whose row count is below indexCoord.segment.minSegmentNumRowsToEnableIndex (default 1024) is exempt: it may
enter the indexed data view and serve queries without its indexes finished. A collection without vector
fields falls back to requiring every scalar index on the collection to be finished. This parameter is not
exported to the default configuration file.`,
		Export: false,
	}
	p.DVForceAllIndexReady.Init(base.mgr)

	p.EnableCompaction = ParamItem{
		Key:          "dataCoord.enableCompaction",
		Version:      "2.0.0",
		DefaultValue: "true",
		Doc: `Switch value to control if to enable segment compaction.
Compaction merges small-size segments into a large segment, and clears the entities deleted beyond the rentention duration of Time Travel.`,
		Export: true,
	}
	p.EnableCompaction.Init(base.mgr)

	p.EnableAutoCompaction = ParamItem{
		Key:          "dataCoord.compaction.enableAutoCompaction",
		Version:      "2.0.0",
		DefaultValue: "true",
		Doc: `Switch value to control if to enable automatic segment compaction during which data coord locates and merges compactable segments in the background.
This configuration takes effect only when dataCoord.enableCompaction is set as true.`,
		Export: true,
	}
	p.EnableAutoCompaction.Init(base.mgr)

	p.EnableTargetBasedCompaction = ParamItem{
		Key:          "dataCoord.compaction.enableTargetBasedCompaction",
		Version:      "3.0.0",
		DefaultValue: "false",
		Doc:          "Whether target-based compaction is enabled.",
		Export:       true,
	}
	p.EnableTargetBasedCompaction.Init(base.mgr)

	p.TargetCompactionMaxEvents = ParamItem{
		Key:          "dataCoord.compaction.target.maxEventsPerReconcile",
		Version:      "3.0.0",
		DefaultValue: "100",
		Doc:          "Maximum number of compaction events emitted by one target reconciliation.",
		Export:       true,
		Formatter: func(value string) string {
			if getAsInt(value) <= 0 {
				mlog.Warn(context.TODO(), "invalid target compaction event limit, using default",
					mlog.String("configured", value),
					mlog.String("default", "100"))
				return "100"
			}
			return value
		},
	}
	p.TargetCompactionMaxEvents.Init(base.mgr)

	p.IndexBasedCompaction = ParamItem{
		Key:          "dataCoord.compaction.indexBasedCompaction",
		Version:      "2.0.0",
		DefaultValue: "true",
		Export:       true,
	}
	p.IndexBasedCompaction.Init(base.mgr)

	p.CompactionTaskPrioritizer = ParamItem{
		Key:          "dataCoord.compaction.taskPrioritizer",
		Version:      "2.5.0",
		DefaultValue: "level",
		Doc: `compaction task prioritizer, options: [default, level, mix].
default is FIFO.
level is prioritized by level: L0 compactions first, then mix compactions, then clustering compactions.
mix is prioritized by level: mix compactions first, then L0 compactions, then clustering compactions.`,
		Export: true,
	}
	p.CompactionTaskPrioritizer.Init(base.mgr)

	p.CompactionTaskQueueCapacity = ParamItem{
		Key:          "dataCoord.compaction.taskQueueCapacity",
		Version:      "2.5.0",
		DefaultValue: "100000",
		Doc:          `compaction task queue size`,
		Export:       true,
	}
	p.CompactionTaskQueueCapacity.Init(base.mgr)

	p.CompactionMaxTaskNum = ParamItem{
		Key:          "dataCoord.compaction.maxTaskNum",
		Version:      "3.0.1",
		DefaultValue: "0",
		Doc: `Soft cap on pending and running compaction tasks: once reached, automatic compaction, including sort compaction and
target-based compaction, stops planning and submitting tasks, so concurrent submissions can briefly exceed it.
Manual compaction, import and the sort of clustering compaction outputs are not capped, nor is the sort of flushed
segments while automatic compaction is disabled. 0 or a negative value means unlimited.`,
		Export: true,
	}
	p.CompactionMaxTaskNum.Init(base.mgr)

	p.CompactionPreAllocateIDExpansionFactor = ParamItem{
		Key:          "dataCoord.compaction.preAllocateIDExpansionFactor",
		Version:      "2.5.8",
		DefaultValue: "10000",
		Doc:          `The expansion factor for pre-allocating IDs during compaction.`,
	}
	p.CompactionPreAllocateIDExpansionFactor.Init(base.mgr)

	p.CompactionRPCTimeout = ParamItem{
		Key:          "dataCoord.compaction.rpcTimeout",
		Version:      "2.2.12",
		DefaultValue: "10",
		Export:       true,
	}
	p.CompactionRPCTimeout.Init(base.mgr)

	p.CompactionMaxParallelTasks = ParamItem{
		Key:          "dataCoord.compaction.maxParallelTaskNum",
		Version:      "2.2.12",
		DefaultValue: "-1",
		Doc:          "Deprecated, see datanode.slot.slotCap",
		Export:       true,
	}
	p.CompactionMaxParallelTasks.Init(base.mgr)

	p.ManifestCommitConcurrency = ParamItem{
		Key:          "dataCoord.manifestCommitConcurrency",
		Version:      "3.0.0",
		DefaultValue: "16",
		Doc:          "Maximum concurrent DataCoord manifest commits across L0 compaction, index and stats publication, schema materialization, and GC. Values are clamped to [1, 256]. Workers start on demand. Read once during metadata initialization; changes require restart.",
		Export:       true,
		Formatter: func(v string) string {
			return strconv.Itoa(min(256, max(1, getAsInt(v))))
		},
	}
	p.ManifestCommitConcurrency.Init(base.mgr)

	p.MinSegmentToMerge = ParamItem{
		Key:          "dataCoord.compaction.min.segment",
		Version:      "2.0.0",
		DefaultValue: "3",
		Doc:          "Deprecated: unused since two-tier compaction. Replaced by fill-rate gate.",
	}
	p.MinSegmentToMerge.Init(base.mgr)

	p.SegmentSmallProportion = ParamItem{
		Key:          "dataCoord.segment.smallProportion",
		Version:      "2.0.0",
		DefaultValue: "0.5",
		Doc:          "Deprecated: unused since two-tier compaction. Replaced by middleSize (idealSize/4) × fillRate.",
		Export:       true,
	}
	p.SegmentSmallProportion.Init(base.mgr)

	p.SegmentCompactableProportion = ParamItem{
		Key:          "dataCoord.segment.compactableProportion",
		Version:      "2.2.1",
		DefaultValue: "0.85",
		Doc:          "Deprecated: fill rate is now a hardcoded constant (0.85) in the two-tier compaction algorithm.",
		Export:       true,
	}
	p.SegmentCompactableProportion.Init(base.mgr)

	p.SegmentExpansionRate = ParamItem{
		Key:          "dataCoord.segment.expansionRate",
		Version:      "2.2.1",
		DefaultValue: "1.25",
		Doc:          "Deprecated: no longer used by the mix compaction planner. Still read by v2 trigger and import paths.",
		Export:       true,
	}
	p.SegmentExpansionRate.Init(base.mgr)

	p.CompactionTimeoutInSeconds = ParamItem{
		Key:          "dataCoord.compaction.timeout",
		Version:      "2.0.0",
		DefaultValue: "900",
	}
	p.CompactionTimeoutInSeconds.Init(base.mgr)

	p.CompactionDropToleranceInSeconds = ParamItem{
		Key:          "dataCoord.compaction.dropTolerance",
		Version:      "2.4.2",
		Doc:          "Compaction task will be cleaned after finish longer than this time(in seconds)",
		DefaultValue: "3600",
		Export:       true,
	}
	p.CompactionDropToleranceInSeconds.Init(base.mgr)

	p.CompactionGCIntervalInSeconds = ParamItem{
		Key:          "dataCoord.compaction.gcInterval",
		Version:      "2.4.7",
		Doc:          "The time interval in seconds for compaction gc",
		DefaultValue: "1800",
		Export:       true,
	}
	p.CompactionGCIntervalInSeconds.Init(base.mgr)

	p.CompactionCheckIntervalInSeconds = ParamItem{
		Key:          "dataCoord.compaction.check.interval",
		Version:      "2.0.0",
		DefaultValue: "3",
	}
	p.CompactionCheckIntervalInSeconds.Init(base.mgr)

	p.CompactionScheduleInterval = ParamItem{
		Key:          "dataCoord.compaction.scheduleInterval",
		Version:      "2.4.21",
		DefaultValue: "500",
		Export:       true,
		Formatter: func(value string) string {
			ms := getAsInt64(value)
			if ms < 100 {
				ms = 100
			}
			return strconv.FormatInt(ms, 10)
		},
		Doc: "The time interval in milliseconds for scheduling compaction tasks. If the configuration setting is below 100ms, it will be adjusted upwards to 100ms",
	}
	p.CompactionScheduleInterval.Init(base.mgr)

	p.CompactionMaxFullSegmentThreshold = ParamItem{
		Key:          "dataCoord.compaction.maxFullSegmentThreshold",
		Version:      "2.6.8",
		DefaultValue: "100",
		Doc:          "Deprecated. Force-merge grouping no longer uses this threshold.",
		Export:       false,
	}
	p.CompactionMaxFullSegmentThreshold.Init(base.mgr)

	const defaultForceMergeMemoryFactor = "4.0"
	forceMergeMemoryFactorFormatter := func(value string) string {
		factor, err := strconv.ParseFloat(value, 64)
		if err != nil || math.IsNaN(factor) || math.IsInf(factor, 0) {
			return defaultForceMergeMemoryFactor
		}
		if factor < 1.0 {
			factor = 1.0
		}
		return strconv.FormatFloat(factor, 'f', -1, 64)
	}

	p.CompactionForceMergeDataNodeMemoryFactor = ParamItem{
		Key:          "dataCoord.compaction.forceMerge.dataNodeMemoryFactor",
		Version:      "2.6.8",
		DefaultValue: defaultForceMergeMemoryFactor,
		Doc:          "Memory safety factor for DataNode during force merge compaction. Max segment size = DataNode memory / factor. Default 4.0 means segments can use up to 1/4 of DataNode memory. Must be >= 1.0.",
		Export:       false,
		Formatter:    forceMergeMemoryFactorFormatter,
	}
	p.CompactionForceMergeDataNodeMemoryFactor.Init(base.mgr)

	p.CompactionForceMergeQueryNodeMemoryFactor = ParamItem{
		Key:          "dataCoord.compaction.forceMerge.queryNodeMemoryFactor",
		Version:      "2.6.8",
		DefaultValue: defaultForceMergeMemoryFactor,
		Doc:          "Memory safety factor for QueryNode when loading segments after force merge. Max segment size = QueryNode memory / factor. Default 4.0 means segments can use up to 1/4 of QueryNode memory. Must be >= 1.0.",
		Export:       false,
		Formatter:    forceMergeMemoryFactorFormatter,
	}
	p.CompactionForceMergeQueryNodeMemoryFactor.Init(base.mgr)

	p.SingleCompactionRatioThreshold = ParamItem{
		Key:          "dataCoord.compaction.single.ratio.threshold",
		Version:      "2.0.0",
		DefaultValue: "0.2",
		Doc:          "The ratio threshold of a segment to trigger a single compaction, default as 0.2",
		Export:       true,
	}
	p.SingleCompactionRatioThreshold.Init(base.mgr)

	p.SingleCompactionDeltaLogMaxSize = ParamItem{
		Key:          "dataCoord.compaction.single.deltalog.maxsize",
		Version:      "2.0.0",
		DefaultValue: "16777216",
		Doc:          "The deltalog size of a segment to trigger a single compaction, default as 16MB",
		Export:       true,
	}
	p.SingleCompactionDeltaLogMaxSize.Init(base.mgr)

	p.SingleCompactionExpiredLogMaxSize = ParamItem{
		Key:          "dataCoord.compaction.single.expiredlog.maxsize",
		Version:      "2.0.0",
		DefaultValue: "10485760",
		Doc:          "The expired log size of a segment to trigger a compaction, default as 10MB",
		Export:       true,
	}
	p.SingleCompactionExpiredLogMaxSize.Init(base.mgr)

	p.SingleCompactionDeltalogMaxNum = ParamItem{
		Key:          "dataCoord.compaction.single.deltalog.maxnum",
		Version:      "2.0.0",
		DefaultValue: "200",
		Doc:          "The deltalog count of a segment to trigger a compaction, default as 200",
		Export:       true,
	}
	p.SingleCompactionDeltalogMaxNum.Init(base.mgr)

	p.StorageVersionCompactionEnabled = ParamItem{
		Key:          "dataCoord.compaction.storageVersion.enabled",
		Version:      "2.6.10",
		DefaultValue: "true",
		Doc:          `Whether compaction can rewrite eligible existing data to the current storage version. This parameter is refreshable.`,
		Export:       false,
	}
	p.StorageVersionCompactionEnabled.Init(base.mgr)

	p.StorageFormatCompactionEnabled = ParamItem{
		Key:          "dataCoord.compaction.storageFormat.enabled",
		Version:      "3.0.0",
		DefaultValue: "false",
		Doc:          "Enable storage format compaction",
		Export:       false,
	}
	p.StorageFormatCompactionEnabled.Init(base.mgr)

	p.StorageVersionCompactionRateLimitTokens = ParamItem{
		Key:          "dataCoord.compaction.storageVersion.rateLimitTokens",
		Version:      "2.6.10",
		DefaultValue: "3",
		Doc:          "The storage version compaction tokens per period, applying rate limit",
		Export:       false,
		Sensitivity:  NonSensitive,
	}
	p.StorageVersionCompactionRateLimitTokens.Init(base.mgr)

	p.StorageVersionCompactionRateLimitInterval = ParamItem{
		Key:          "dataCoord.compaction.storageVersion.rateLimitInterval",
		Version:      "2.6.10",
		DefaultValue: "120",
		Doc:          "The storage version compaction rate limit interval, in seconds",
		Export:       false,
	}
	p.StorageVersionCompactionRateLimitInterval.Init(base.mgr)

	p.StorageVersionCompactionSessionVersionRequirement = ParamItem{
		Key:          "dataCoord.compaction.storageVersion.sessionVersionRequirement",
		Version:      "2.6.10",
		DefaultValue: "2.6.9",
		Doc:          "The minimal session version requirements for triggering storage version upgrade compaction",
		Export:       false,
	}
	p.StorageVersionCompactionSessionVersionRequirement.Init(base.mgr)

	p.MaxFragmentsPerGroup = ParamItem{
		Key:          "dataCoord.compaction.maxFragmentsPerGroup",
		Version:      "2.6.0",
		DefaultValue: "8",
		Doc:          "maximum number of fragment segments allowed per channel-partition group before fragment-tier compaction triggers",
		Export:       true,
	}
	p.MaxFragmentsPerGroup.Init(base.mgr)

	p.TwoTierCompaction = ParamItem{
		Key:          "dataCoord.compaction.twoTierCompaction",
		Version:      "2.6.0",
		DefaultValue: "false",
		Doc:          "whether to use the two-tier (full + fragment) compaction algorithm instead of the legacy algorithm",
		Export:       false,
	}
	p.TwoTierCompaction.Init(base.mgr)

	p.GlobalCompactionInterval = ParamItem{
		Key:          "dataCoord.compaction.global.interval",
		Version:      "2.0.0",
		DefaultValue: "60",
		Doc:          "deprecated",
	}
	p.GlobalCompactionInterval.Init(base.mgr)

	p.CompactionExpiryTolerance = ParamItem{
		Key:          "dataCoord.compaction.expiry.tolerance",
		Version:      "2.5.0",
		DefaultValue: "-1",
		Doc:          "tolerant duration in hours for expiry data, negative value means no toleration and equivalent to zero",
		Export:       true,
	}
	p.CompactionExpiryTolerance.Init(base.mgr)

	p.BumpSchemaVersionCompactionEnabled = ParamItem{
		Key:          "dataCoord.compaction.bumpSchemaVersion.enabled",
		Version:      "3.0.0",
		DefaultValue: "false",
		Doc:          "Enable schema version bump compaction",
		Export:       true,
	}
	p.BumpSchemaVersionCompactionEnabled.Init(base.mgr)

	p.BumpSchemaVersionCompactionTriggerInterval = ParamItem{
		Key:          "dataCoord.compaction.bumpSchemaVersion.triggerInterval",
		Version:      "3.0.0",
		Doc:          "The time interval in seconds for trigger schema bump compaction",
		DefaultValue: "20",
		Export:       true,
	}
	p.BumpSchemaVersionCompactionTriggerInterval.Init(base.mgr)

	p.MixCompactionTriggerInterval = ParamItem{
		Key:          "dataCoord.compaction.mix.triggerInterval",
		Version:      "2.4.15",
		Doc:          "The time interval in seconds to trigger mix compaction",
		DefaultValue: "60",
		Export:       true,
	}
	p.MixCompactionTriggerInterval.Init(base.mgr)

	p.L0CompactionTriggerInterval = ParamItem{
		Key:          "dataCoord.compaction.levelzero.triggerInterval",
		Version:      "2.4.15",
		Doc:          "The time interval in seconds for trigger L0 compaction",
		DefaultValue: "10",
		Export:       true,
	}
	p.L0CompactionTriggerInterval.Init(base.mgr)

	p.SyncSegmentsInterval = ParamItem{
		Key:          "dataCoord.syncSegmentsInterval",
		Version:      "2.4.6",
		Doc:          "The time interval for regularly syncing segments",
		DefaultValue: "300", // 5 * 60 seconds
		Export:       true,
	}
	p.SyncSegmentsInterval.Init(base.mgr)

	p.LevelZeroCompactionTriggerMinSize = ParamItem{
		Key:          "dataCoord.compaction.levelzero.forceTrigger.minSize",
		Version:      "2.4.0",
		Doc:          "The minimum size in bytes to force trigger a LevelZero Compaction, default as 8MB",
		DefaultValue: "8388608",
		Export:       true,
	}
	p.LevelZeroCompactionTriggerMinSize.Init(base.mgr)

	p.LevelZeroCompactionTriggerMaxSize = ParamItem{
		Key:          "dataCoord.compaction.levelzero.forceTrigger.maxSize",
		Version:      "2.4.0",
		Doc:          "The maxmum size in bytes to force trigger a LevelZero Compaction, default as 64MB",
		DefaultValue: "67108864",
		Export:       true,
	}
	p.LevelZeroCompactionTriggerMaxSize.Init(base.mgr)

	p.LevelZeroCompactionTriggerDeltalogMinNum = ParamItem{
		Key:          "dataCoord.compaction.levelzero.forceTrigger.deltalogMinNum",
		Version:      "2.4.0",
		Doc:          "The minimum number of deltalog files to force trigger a LevelZero Compaction",
		DefaultValue: "10",
		Export:       true,
	}
	p.LevelZeroCompactionTriggerDeltalogMinNum.Init(base.mgr)

	p.LevelZeroCompactionTriggerDeltalogMaxNum = ParamItem{
		Key:          "dataCoord.compaction.levelzero.forceTrigger.deltalogMaxNum",
		Version:      "2.4.0",
		Doc:          "The maxmum number of deltalog files to force trigger a LevelZero Compaction, default as 1000",
		DefaultValue: "1000",
		Export:       true,
	}
	p.LevelZeroCompactionTriggerDeltalogMaxNum.Init(base.mgr)

	p.LevelZeroCompactionForceSelectAll = ParamItem{
		Key:          "dataCoord.compaction.levelzero.forceSelectAllSegments",
		Version:      "2.6.15",
		DefaultValue: "false",
		Doc: "When enabled, L0 compaction selects all L1/L2 segments regardless of position filtering. " +
			"Use during repair to bypass wrong StartPosition metadata from the import position bug.",
		Export: false,
	}
	p.LevelZeroCompactionForceSelectAll.Init(base.mgr)

	p.IndexMemSizeEstimateMultiplier = ParamItem{
		Key:          "dataCoord.index.memSizeEstimateMultiplier",
		Version:      "2.4.19",
		DefaultValue: "2",
		Doc:          "When the memory size is not setup by index procedure, multiplier to estimate the memory size of index data",
		Export:       true,
	}
	p.IndexMemSizeEstimateMultiplier.Init(base.mgr)

	p.IndexStorePathVersion = ParamItem{
		Key:          "dataCoord.index.storePathVersion",
		Version:      "3.0.0",
		DefaultValue: "0",
		Doc: `Object storage layout for newly built segment index files. 0: index_files/{buildID}/{indexVersion}/{partitionID}/{segmentID}, 1: index_v1/{collectionID}/{partitionID}/{segmentID}/{buildID}/{indexVersion}. Any other value falls back to 0.
Layout 1 cannot be read by 2.6, so enabling it commits the upgrade and gives up the ability to roll back to 2.6. Existing index files keep the layout they were built with, so this switch only affects index files built from now on.
Layout 1 is additionally gated on no QueryNode still reporting an older release line, so setting this to 1 during a 2.6 -> 3.0 upgrade still builds layout 0 until every QueryNode is upgraded. That check reads the version each QueryNode publishes in its session, which is a per-release-line constant, so it separates 2.6.x from 3.0.x but does not differentiate binaries within the same release line.`,
		Export: true,
	}
	p.IndexStorePathVersion.Init(base.mgr)

	p.WriteSegmentIndexToManifest = ParamItem{
		Key:          "dataCoord.index.writeSegmentIndexToManifest",
		Version:      "3.0.0",
		DefaultValue: "true",
		Doc: `Publish new StorageV3 index builds as SegmentInfo summaries and keep their file lists in segment manifests. Requires Loon FFI.
New StorageV3 tasks select path version 2 under the segment's _index directory. Tasks keep the layout selected at creation across restarts. Disabling publication directs new tasks to etcd. Existing summaries remain readable.
Keep the switch disabled during a mixed-binary rollout. Enable it after upgrading all coordinators, DataNodes and QueryNodes. StorageV1/V2 and historical local files that require relocation remain catalog-backed.`,
		Export: true,
	}
	p.WriteSegmentIndexToManifest.Init(base.mgr)

	p.SegmentIndexManifestLoadConcurrency = ParamItem{
		Key:          "dataCoord.index.segmentIndexManifestLoadConcurrency",
		Version:      "3.0.0",
		DefaultValue: "64",
		Formatter: func(v string) string {
			return strconv.Itoa(min(256, max(1, getAsInt(v))))
		},
		Doc:    `Concurrency of on-demand StorageV3 manifest index reads. Values are clamped to [1, 256] and capped by positive minio.maxConnections values. Load, restore and GC share this budget.`,
		Export: true,
	}
	p.SegmentIndexManifestLoadConcurrency.Init(base.mgr)

	p.ManifestIndexBackfillEnabled = ParamItem{
		Key:          "dataCoord.index.manifestIndexBackfill.enabled",
		Version:      "3.0.1",
		DefaultValue: "false",
		Doc: `Migrate eligible finished StorageV3 index catalog rows into segment manifests and summaries. Requires effective dataCoord.index.writeSegmentIndexToManifest.
Restart DataCoord to start an inspector that was disabled at startup. A running inspector checks both settings before each scan.
Migrated indexes remain readable when backfill is disabled. Historical local artifacts that require file relocation remain catalog-backed.`,
		Export: true,
	}
	p.ManifestIndexBackfillEnabled.Init(base.mgr)

	p.ManifestIndexBackfillInterval = ParamItem{
		Key:          "dataCoord.index.manifestIndexBackfill.interval",
		Version:      "3.0.1",
		DefaultValue: "60",
		Doc:          "Interval in seconds between manifest index backfill scans while work remains. Empty scans stop the timer; new catalog-backed finished index records wake the inspector.",
		Export:       true,
	}
	p.ManifestIndexBackfillInterval.Init(base.mgr)

	p.ManifestIndexBackfillBatchSize = ParamItem{
		Key:          "dataCoord.index.manifestIndexBackfill.batchSize",
		Version:      "3.0.1",
		DefaultValue: "1000",
		Formatter: func(v string) string {
			batchSize := getAsInt(v)
			if batchSize < 1 {
				return "1"
			}
			return strconv.Itoa(batchSize)
		},
		Doc:    "Target number of SegmentIndex catalog records migrated per scan. Whole segments are selected, so the last segment may exceed this budget; the pending gauge counts the full backlog.",
		Export: true,
	}
	p.ManifestIndexBackfillBatchSize.Init(base.mgr)

	p.ManifestIndexBackfillConcurrency = ParamItem{
		Key:          "dataCoord.index.manifestIndexBackfill.concurrency",
		Version:      "3.0.1",
		DefaultValue: "16",
		Formatter: func(v string) string {
			concurrency := getAsInt(v)
			if concurrency < 1 {
				return "1"
			}
			// The pool backend stores capacity as int32; a larger value wraps
			// negative and blocks Submit forever.
			if concurrency > math.MaxInt32 {
				return strconv.Itoa(math.MaxInt32)
			}
			return strconv.Itoa(concurrency)
		},
		Doc:    "Number of segments whose manifest index backfill may run in parallel. Each segment batches its indexes into one commit unless the etcd transaction operation limit requires splitting.",
		Export: true,
	}
	p.ManifestIndexBackfillConcurrency.Init(base.mgr)

	p.HybridIndexLowCardinalityIndexType = ParamItem{
		Key:          "dataCoord.index.hybridIndex.lowCardinalityIndexType",
		Version:      "2.6.10",
		DefaultValue: "BITMAP",
		Doc:          "Index type for low cardinality fields in hybrid index. Does not apply to Array types (always BITMAP).",
		Export:       false,
	}
	p.HybridIndexLowCardinalityIndexType.Init(base.mgr)

	p.HybridIndexHighCardinalityIndexType = ParamItem{
		Key:          "dataCoord.index.hybridIndex.highCardinalityIndexType",
		Version:      "2.6.10",
		DefaultValue: "STL_SORT",
		Doc:          "Index type for high cardinality fields in hybrid index. Array types use a separate version-dependent SORT/INVERTED selection policy.",
		Export:       false,
	}
	p.HybridIndexHighCardinalityIndexType.Init(base.mgr)

	p.MultiScalarIndexEnable = ParamItem{
		Key:          "dataCoord.index.multiScalarIndex.enable",
		Version:      "3.1.0",
		DefaultValue: "false",
		Export:       true,
		PanicIfEmpty: false,
		Doc:          "Whether one scalar field may carry several indexes.",
	}
	p.MultiScalarIndexEnable.Init(base.mgr)

	p.MultiScalarIndexMaxNumPerField = ParamItem{
		Key:          "dataCoord.index.multiScalarIndex.maxNumPerField",
		Version:      "3.1.0",
		DefaultValue: "10",
		Export:       true,
		Doc:          "Maximum number of scalar indexes allowed on a single scalar field or on a single JSON path.",
		Formatter: func(v string) string {
			if n := getAsInt(v); n > 0 {
				return strconv.Itoa(n)
			}
			return "10"
		},
	}
	p.MultiScalarIndexMaxNumPerField.Init(base.mgr)

	p.ClusteringCompactionEnable = ParamItem{
		Key:          "dataCoord.compaction.clustering.enable",
		Version:      "2.4.7",
		DefaultValue: "false",
		Doc:          "Enable clustering compaction",
		Export:       true,
	}
	p.ClusteringCompactionEnable.Init(base.mgr)

	p.ClusteringCompactionAutoEnable = ParamItem{
		Key:          "dataCoord.compaction.clustering.autoEnable",
		Version:      "2.4.7",
		DefaultValue: "false",
		Doc:          "Enable auto clustering compaction",
		Export:       true,
	}
	p.ClusteringCompactionAutoEnable.Init(base.mgr)

	p.ClusteringCompactionTriggerInterval = ParamItem{
		Key:          "dataCoord.compaction.clustering.triggerInterval",
		Version:      "2.4.7",
		DefaultValue: "600",
		Doc:          "clustering compaction trigger interval in seconds",
		Export:       true,
	}
	p.ClusteringCompactionTriggerInterval.Init(base.mgr)

	p.ClusteringCompactionMinInterval = ParamItem{
		Key:          "dataCoord.compaction.clustering.minInterval",
		Version:      "2.4.7",
		Doc:          "The minimum interval between clustering compaction executions of one collection, to avoid redundant compaction",
		DefaultValue: "3600",
		Export:       true,
	}
	p.ClusteringCompactionMinInterval.Init(base.mgr)

	p.ClusteringCompactionMaxInterval = ParamItem{
		Key:          "dataCoord.compaction.clustering.maxInterval",
		Version:      "2.4.7",
		Doc:          "If a collection haven't been clustering compacted for longer than maxInterval, force compact",
		DefaultValue: "86400",
		Export:       true,
	}
	p.ClusteringCompactionMaxInterval.Init(base.mgr)

	p.ClusteringCompactionNewDataSizeThreshold = ParamItem{
		Key:          "dataCoord.compaction.clustering.newDataSizeThreshold",
		Version:      "2.4.7",
		Doc:          "If new data size is large than newDataSizeThreshold, execute clustering compaction",
		DefaultValue: "512m",
		Export:       true,
	}
	p.ClusteringCompactionNewDataSizeThreshold.Init(base.mgr)

	p.ClusteringCompactionTimeoutInSeconds = ParamItem{
		Key:          "dataCoord.compaction.clustering.timeout",
		Version:      "2.4.7",
		DefaultValue: "3600",
	}
	p.ClusteringCompactionTimeoutInSeconds.Init(base.mgr)

	p.ClusteringCompactionPreferSegmentSizeRatio = ParamItem{
		Key:          "dataCoord.compaction.clustering.preferSegmentSizeRatio",
		Version:      "2.4.7",
		DefaultValue: "0.8",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.ClusteringCompactionPreferSegmentSizeRatio.Init(base.mgr)

	p.ClusteringCompactionMaxSegmentSizeRatio = ParamItem{
		Key:          "dataCoord.compaction.clustering.maxSegmentSizeRatio",
		Version:      "2.4.7",
		DefaultValue: "1.0",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.ClusteringCompactionMaxSegmentSizeRatio.Init(base.mgr)

	p.ClusteringCompactionMaxTrainSizeRatio = ParamItem{
		Key:          "dataCoord.compaction.clustering.maxTrainSizeRatio",
		Version:      "2.4.7",
		DefaultValue: "0.8",
		Doc:          "max data size ratio in Kmeans train, if larger than it, will down sampling to meet this limit",
		Export:       true,
	}
	p.ClusteringCompactionMaxTrainSizeRatio.Init(base.mgr)

	p.ClusteringCompactionMaxCentroidsNum = ParamItem{
		Key:          "dataCoord.compaction.clustering.maxCentroidsNum",
		Version:      "2.4.7",
		DefaultValue: "10240",
		Doc:          "maximum centroids number in Kmeans train",
		Export:       true,
	}
	p.ClusteringCompactionMaxCentroidsNum.Init(base.mgr)

	p.ClusteringCompactionMinCentroidsNum = ParamItem{
		Key:          "dataCoord.compaction.clustering.minCentroidsNum",
		Version:      "2.4.7",
		DefaultValue: "16",
		Doc:          "minimum centroids number in Kmeans train",
		Export:       true,
	}
	p.ClusteringCompactionMinCentroidsNum.Init(base.mgr)

	p.ClusteringCompactionMinClusterSizeRatio = ParamItem{
		Key:          "dataCoord.compaction.clustering.minClusterSizeRatio",
		Version:      "2.4.7",
		DefaultValue: "0.01",
		Doc:          "minimum cluster size / avg size in Kmeans train",
		Export:       true,
	}
	p.ClusteringCompactionMinClusterSizeRatio.Init(base.mgr)

	p.ClusteringCompactionMaxClusterSizeRatio = ParamItem{
		Key:          "dataCoord.compaction.clustering.maxClusterSizeRatio",
		Version:      "2.4.7",
		DefaultValue: "10",
		Doc:          "maximum cluster size / avg size in Kmeans train",
		Export:       true,
	}
	p.ClusteringCompactionMaxClusterSizeRatio.Init(base.mgr)

	p.ClusteringCompactionMaxClusterSize = ParamItem{
		Key:          "dataCoord.compaction.clustering.maxClusterSize",
		Version:      "2.4.7",
		DefaultValue: "5g",
		Doc:          "maximum cluster size in Kmeans train",
		Export:       true,
	}
	p.ClusteringCompactionMaxClusterSize.Init(base.mgr)

	p.ClusterIndexEnable = ParamItem{
		Key:          "dataCoord.clusterIndex.enable",
		Version:      "3.1.0",
		DefaultValue: "false",
		Doc:          "Enable Cluster Index background tasks (Init / Shuffle / Refresh).",
		Export:       true,
	}
	p.ClusterIndexEnable.Init(base.mgr)

	p.ClusterIndexAutoEnable = ParamItem{
		Key:          "dataCoord.clusterIndex.autoEnable",
		Version:      "3.1.0",
		DefaultValue: "false",
		Doc:          "Enable automatic Cluster Index background patrol and scheduling.",
		Export:       true,
	}
	p.ClusterIndexAutoEnable.Init(base.mgr)

	p.ClusterIndexInitDataSizeMultiplierLimit = ParamItem{
		Key:          "dataCoord.clusterIndex.initDataSizeMultiplierLimit",
		Version:      "3.1.0",
		DefaultValue: "10",
		Doc:          "Minimum sorted L1 data size (multiplier of max segment size) required at ClusterStatsInit admission.",
		Export:       true,
	}
	p.ClusterIndexInitDataSizeMultiplierLimit.Init(base.mgr)

	p.ClusterIndexPreferSegmentSizeRatio = ParamItem{
		Key:          "dataCoord.clusterIndex.preferSegmentSizeRatio",
		Version:      "3.1.0",
		DefaultValue: "0.9",
		Doc:          "Preferred target segment size ratio relative to max segment size for initial cluster grouping.",
		Export:       true,
	}
	p.ClusterIndexPreferSegmentSizeRatio.Init(base.mgr)

	p.ClusterIndexGroupSplitSizeMultiplier = ParamItem{
		Key:          "dataCoord.clusterIndex.groupSplitSizeMultiplier",
		Version:      "3.1.0",
		DefaultValue: "2.0",
		Doc:          "Multiplier on maxSegmentRows defining R_max_group for online Group Split.",
		Export:       true,
	}
	p.ClusterIndexGroupSplitSizeMultiplier.Init(base.mgr)

	p.ClusterIndexGroupDeleteRatio = ParamItem{
		Key:          "dataCoord.clusterIndex.groupDeleteRatio",
		Version:      "3.1.0",
		DefaultValue: "0.10",
		Doc:          "Fraction of R_max_seg below which lineage-free groups shrink or merge.",
		Export:       true,
	}
	p.ClusterIndexGroupDeleteRatio.Init(base.mgr)

	p.ClusterIndexMaxActiveGroups = ParamItem{
		Key:          "dataCoord.clusterIndex.maxActiveGroups",
		Version:      "3.1.0",
		DefaultValue: "384",
		Formatter: func(v string) string {
			val, err := strconv.Atoi(v)
			if err != nil || val < 1 {
				return "1"
			}
			if val > 384 {
				return "384"
			}
			return strconv.Itoa(val)
		},
		Doc:    "Maximum active writable groups per ClusterScope (plus 16 reserved turnover slots, 400 total).",
		Export: true,
	}
	p.ClusterIndexMaxActiveGroups.Init(base.mgr)

	p.ClusterIndexShuffleL1Ratio = ParamItem{
		Key:          "dataCoord.clusterIndex.shuffleL1Ratio",
		Version:      "3.1.0",
		DefaultValue: "0.10",
		Doc:          "Minimum pending sorted L1 row ratio pendingL1 / (pendingL1 + currentL2) to trigger L1 Shuffle.",
		Export:       true,
	}
	p.ClusterIndexShuffleL1Ratio.Init(base.mgr)

	p.ClusterIndexShuffleL1MaxWait = ParamItem{
		Key:          "dataCoord.clusterIndex.shuffleL1MaxWait",
		Version:      "3.1.0",
		DefaultValue: "86400",
		Doc:          "Maximum wait duration in seconds (default 24h) before pending sorted L1 segments automatically trigger L1 Shuffle.",
		Export:       true,
	}
	p.ClusterIndexShuffleL1MaxWait.Init(base.mgr)

	p.ClusterIndexShuffleL1MaxBatchSegments = ParamItem{
		Key:          "dataCoord.clusterIndex.shuffleL1MaxBatchSegments",
		Version:      "3.1.0",
		DefaultValue: "128",
		Formatter: func(v string) string {
			val, err := strconv.Atoi(v)
			if err != nil || val < 1 {
				return "1"
			}
			return strconv.Itoa(val)
		},
		Doc:    "Maximum input L1 segments packed into a single L1 Shuffle batch.",
		Export: true,
	}
	p.ClusterIndexShuffleL1MaxBatchSegments.Init(base.mgr)

	p.ClusterIndexShuffleCrossGroupThreshold = ParamItem{
		Key:          "dataCoord.clusterIndex.shuffleCrossGroupThreshold",
		Version:      "3.1.0",
		DefaultValue: "0.05",
		Doc:          "Cross-group migration ratio threshold (cross_group_ratio) to trigger L2 Shuffle.",
		Export:       true,
	}
	p.ClusterIndexShuffleCrossGroupThreshold.Init(base.mgr)

	p.ClusterIndexShuffleCrossClusterThreshold = ParamItem{
		Key:          "dataCoord.clusterIndex.shuffleCrossClusterThreshold",
		Version:      "3.1.0",
		DefaultValue: "0.15",
		Doc:          "Cross-cluster switch ratio threshold (cross_cluster_ratio) to trigger Vector L2 Shuffle.",
		Export:       true,
	}
	p.ClusterIndexShuffleCrossClusterThreshold.Init(base.mgr)

	p.ClusterIndexShuffleL2BatchRatio = ParamItem{
		Key:          "dataCoord.clusterIndex.shuffleL2BatchRatio",
		Version:      "3.1.0",
		DefaultValue: "0.05",
		Formatter: func(v string) string {
			val, err := strconv.ParseFloat(v, 64)
			if err != nil || math.IsNaN(val) || math.IsInf(val, 0) || val <= 0 {
				return "0.05"
			}
			if val > 1.0 {
				return "1.0"
			}
			return v
		},
		Doc:    "Per-batch source-row slicing cap as a fraction of scope L2 rows for multi-group L2 Shuffle (not an accumulation threshold).",
		Export: true,
	}
	p.ClusterIndexShuffleL2BatchRatio.Init(base.mgr)

	p.ClusterIndexShuffleL2MaxInflightRatio = ParamItem{
		Key:          "dataCoord.clusterIndex.shuffleL2MaxInflightRatio",
		Version:      "3.1.0",
		DefaultValue: "0.10",
		Formatter: func(v string) string {
			val, err := strconv.ParseFloat(v, 64)
			if err != nil || math.IsNaN(val) || math.IsInf(val, 0) || val <= 0 {
				return "0.10"
			}
			if val > 1.0 {
				return "1.0"
			}
			return v
		},
		Doc:    "Per-scope in-flight plus awaiting-handoff L2 Shuffle source-row cap as a fraction of scope L2 rows.",
		Export: true,
	}
	p.ClusterIndexShuffleL2MaxInflightRatio.Init(base.mgr)

	p.ClusterIndexShuffleL2MaxBatchSegments = ParamItem{
		Key:          "dataCoord.clusterIndex.shuffleL2MaxBatchSegments",
		Version:      "3.1.0",
		DefaultValue: "128",
		Formatter: func(v string) string {
			val, err := strconv.Atoi(v)
			if err != nil || val < 1 {
				return "1"
			}
			return strconv.Itoa(val)
		},
		Doc:    "Maximum input L2 segments packed into a single multi-group L2 Shuffle batch.",
		Export: true,
	}
	p.ClusterIndexShuffleL2MaxBatchSegments.Init(base.mgr)

	p.ClusterIndexRefreshPatrolInterval = ParamItem{
		Key:          "dataCoord.clusterIndex.refreshPatrolInterval",
		Version:      "3.1.0",
		DefaultValue: "60",
		Doc:          "Interval in seconds for ClusterStatsRefresh patrol checks.",
		Export:       true,
	}
	p.ClusterIndexRefreshPatrolInterval.Init(base.mgr)

	p.ClusterIndexRefreshDeltaRatio = ParamItem{
		Key:          "dataCoord.clusterIndex.refreshDeltaRatio",
		Version:      "3.1.0",
		DefaultValue: "0.15",
		Doc:          "Changed rows / max(1, current_L2_rows) ratio threshold for ClusterStatsRefresh.",
		Export:       true,
	}
	p.ClusterIndexRefreshDeltaRatio.Init(base.mgr)

	p.ClusterIndexRefreshMinDeltaRows = ParamItem{
		Key:          "dataCoord.clusterIndex.refreshMinDeltaRows",
		Version:      "3.1.0",
		DefaultValue: "10000",
		Doc:          "Minimum open_batch changed rows required alongside refreshDeltaRatio.",
		Export:       true,
	}
	p.ClusterIndexRefreshMinDeltaRows.Init(base.mgr)

	p.ClusterIndexMaxPendingDeltaFiles = ParamItem{
		Key:          "dataCoord.clusterIndex.maxPendingDeltaFiles",
		Version:      "3.1.0",
		DefaultValue: "512",
		Doc:          "Maximum pending CompactionDelta files in open_batch before triggering ClusterStatsRefresh.",
		Export:       true,
	}
	p.ClusterIndexMaxPendingDeltaFiles.Init(base.mgr)

	p.ClusterIndexSnapshotGCRetainVersions = ParamItem{
		Key:          "dataCoord.clusterIndex.snapshotGCRetainVersions",
		Version:      "3.1.0",
		DefaultValue: "2",
		Doc:          "Number of recent historical ClusterStatsSnapshot versions retained per scope.",
		Export:       true,
	}
	p.ClusterIndexSnapshotGCRetainVersions.Init(base.mgr)

	p.ClusterIndexSnapshotGCRetainDuration = ParamItem{
		Key:          "dataCoord.clusterIndex.snapshotGCRetainDuration",
		Version:      "3.1.0",
		DefaultValue: "600",
		Doc:          "Retention duration in seconds for unreferenced ClusterStatsSnapshot directories.",
		Export:       true,
	}
	p.ClusterIndexSnapshotGCRetainDuration.Init(base.mgr)

	p.ClusterIndexClusterTrainSizeLimit = ParamItem{
		Key:          "dataCoord.clusterIndex.clusterTrainSizeLimit",
		Version:      "3.1.0",
		DefaultValue: "4096",
		Doc:          "Maximum sampled training data size in MB for ClusterStatsInit (default 4096 MB); actual sample size is min(clusterTrainSizeLimit, raw * trainSampleRatio).",
		Export:       true,
	}
	p.ClusterIndexClusterTrainSizeLimit.Init(base.mgr)

	p.ClusterIndexMaxFragmentsPerGroup = ParamItem{
		Key:          "dataCoord.clusterIndex.maxFragmentsPerGroup",
		Version:      "3.1.0",
		DefaultValue: "2",
		Formatter: func(v string) string {
			val, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				return "2"
			}
			if val < 1 {
				return "1"
			}
			return strconv.FormatInt(val, 10)
		},
		Doc:    "Maximum number of fragment segments allowed per Cluster L2 group (cluster_group_id > 0) before fragment-tier compaction triggers (minimum 1).",
		Export: true,
	}
	p.ClusterIndexMaxFragmentsPerGroup.Init(base.mgr)

	p.ClusterIndexCompactionMiddleSizeRatio = ParamItem{
		Key:          "dataCoord.clusterIndex.compactionMiddleSizeRatio",
		Version:      "3.1.0",
		DefaultValue: "0.5",
		Formatter: func(v string) string {
			trimmed := strings.TrimSpace(v)
			val, err := strconv.ParseFloat(trimmed, 64)
			if err != nil || math.IsNaN(val) || math.IsInf(val, 0) || val <= 0.1 || val > 0.5 {
				return "0.5"
			}
			return trimmed
		},
		Doc:    "Target middle-tier segment size ratio relative to expected segment size for Cluster L2 group TwoTier compaction, in (0.1, 0.5] (invalid values fall back to 0.5).",
		Export: true,
	}
	p.ClusterIndexCompactionMiddleSizeRatio.Init(base.mgr)

	p.initClusterIndexVectorParams(base)

	p.ClusterIndexVectorTrainSampleRatio = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.trainSampleRatio",
		Version:      "3.1.0",
		DefaultValue: "0.10",
		Doc:          "Fraction of input rows sampled for initial K-Means training, in (0, 1].",
		Export:       true,
	}
	p.ClusterIndexVectorTrainSampleRatio.Init(base.mgr)

	p.ClusterIndexVectorScalarSampleRows = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.scalarSampleRows",
		Version:      "3.1.0",
		DefaultValue: "512",
		Doc:          "Maximum scalar candidates per vector Init or Refresh snapshot (0 disables sampling, capped at 8192).",
		Export:       true,
	}
	p.ClusterIndexVectorScalarSampleRows.Init(base.mgr)

	p.ClusterIndexVectorScalarSampleRatio = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.scalarSampleRatio",
		Version:      "3.1.0",
		DefaultValue: "1.0",
		Doc:          "Fraction of physical rows sampled before applying scalarSampleRows, in [0, 1].",
		Export:       true,
	}
	p.ClusterIndexVectorScalarSampleRatio.Init(base.mgr)

	p.ClusterIndexVectorScalarSampleMaxBytes = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.scalarSampleMaxBytes",
		Version:      "3.1.0",
		DefaultValue: "4194304",
		Formatter: func(v string) string {
			val, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil || val < 0 {
				return "4194304"
			}
			if val > 64<<20 {
				return strconv.FormatInt(64<<20, 10)
			}
			return strconv.FormatInt(val, 10)
		},
		Doc:    "Maximum uncompressed or compressed scalar sample size in bytes per vector Init or Refresh snapshot (default 4 MiB, 0 disables sampling, capped at 64 MiB).",
		Export: true,
	}
	p.ClusterIndexVectorScalarSampleMaxBytes.Init(base.mgr)

	p.ClusterIndexVectorScalarFallbackPassRatio = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.scalarFallbackPassRatio",
		Version:      "3.1.0",
		DefaultValue: "0.01",
		Formatter: func(v string) string {
			val, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
			if err != nil || math.IsNaN(val) || math.IsInf(val, 0) || val < 0 {
				return "0.01"
			}
			if val > 1.0 {
				return "1.0"
			}
			return v
		},
		Doc:    "Minimum estimated scalar filter pass ratio below which vector routing skips headTopK probing and segment pruning (default 0.01, 0 disables fallback).",
		Export: true,
	}
	p.ClusterIndexVectorScalarFallbackPassRatio.Init(base.mgr)

	p.ClusterIndexVectorCentroidGrowthExponent = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.centroidGrowthExponent",
		Version:      "3.1.0",
		DefaultValue: "0.301",
		Doc:          "Power-law exponent k in target centroid curve K*(N) = clamp(100K * (N / 100M)^k, minCentroids, maxCentroids).",
		Export:       true,
	}
	p.ClusterIndexVectorCentroidGrowthExponent.Init(base.mgr)

	p.ClusterIndexVectorMinCentroids = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.minCentroids",
		Version:      "3.1.0",
		DefaultValue: "1000",
		Doc:          "Minimum target centroids K_min for Vector Cluster Index.",
		Export:       true,
	}
	p.ClusterIndexVectorMinCentroids.Init(base.mgr)

	p.ClusterIndexVectorMaxCentroids = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.maxCentroids",
		Version:      "3.1.0",
		DefaultValue: "1000000",
		Doc:          "Maximum target centroids K_max for Vector Cluster Index.",
		Export:       true,
	}
	p.ClusterIndexVectorMaxCentroids.Init(base.mgr)

	p.ClusterIndexVectorCentroidSplitRatio = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.centroidSplitRatio",
		Version:      "3.1.0",
		DefaultValue: "5.0",
		Doc:          "Overload multiplier L_split = 5.0 * L_target above which writable centroids split.",
		Export:       true,
	}
	p.ClusterIndexVectorCentroidSplitRatio.Init(base.mgr)

	p.ClusterIndexVectorCentroidDeleteRatio = ParamItem{
		Key:          "dataCoord.clusterIndex.vector.centroidDeleteRatio",
		Version:      "3.1.0",
		DefaultValue: "0.05",
		Doc:          "Residual shrink multiplier L_del = 0.05 * L_target below which unprotected centroids are disabled.",
		Export:       true,
	}
	p.ClusterIndexVectorCentroidDeleteRatio.Init(base.mgr)

	p.EnableGarbageCollection = ParamItem{
		Key:          "dataCoord.enableGarbageCollection",
		Version:      "2.0.0",
		DefaultValue: "true",
		Doc:          "Switch value to control if to enable garbage collection to clear the discarded data in MinIO or S3 service.",
		Export:       true,
	}
	p.EnableGarbageCollection.Init(base.mgr)

	p.GCInterval = ParamItem{
		Key:          "dataCoord.gc.interval",
		Version:      "2.0.0",
		DefaultValue: "3600",
		Doc:          "The interval at which data coord performs garbage collection, unit: second.",
		Export:       true,
	}
	p.GCInterval.Init(base.mgr)

	p.PKIndexGCInterval = ParamItem{
		Key:          "dataCoord.pkindex.gc.interval",
		Version:      "3.1.0-beta",
		DefaultValue: "3600",
		Doc:          "The interval at which data coord runs garbage collection for primary key index files, unit: second.",
		Export:       true,
	}
	p.PKIndexGCInterval.Init(base.mgr)

	p.PKIndexGCGrace = ParamItem{
		Key:          "dataCoord.pkindex.gc.grace",
		Version:      "3.1.0-beta",
		DefaultValue: "86400",
		Doc:          "Garbage collection keeps an unreferenced primary key index file for at least this time after its last modification, unit: second. The minimum is 600 (10 minutes); a lower value disables the garbage collection of primary key index files.",
		Export:       true,
	}
	p.PKIndexGCGrace.Init(base.mgr)

	p.PKIndexManifestRetainVersions = ParamItem{
		Key:          "dataCoord.pkindex.gc.manifestRetainVersions",
		Version:      "3.1.0-beta",
		DefaultValue: "8",
		Doc:          "The number of the newest primary key index manifest versions that garbage collection keeps for each vchannel.",
		Export:       true,
	}
	p.PKIndexManifestRetainVersions.Init(base.mgr)

	p.PKIndexManifestRetainDuration = ParamItem{
		Key:          "dataCoord.pkindex.gc.manifestRetainDuration",
		Version:      "3.1.0-beta",
		DefaultValue: "3600",
		Doc:          "Garbage collection keeps every primary key index manifest version written within this time, unit: second.",
		Export:       true,
	}
	p.PKIndexManifestRetainDuration.Init(base.mgr)

	p.PKIndexCompactionL0Trigger = ParamItem{
		Key:          "dataCoord.pkindex.compaction.l0Trigger",
		Version:      "3.1.0-beta",
		DefaultValue: "4",
		Doc:          "Number of flushed (L0) tables of a vchannel that triggers their merge into a run.",
		Export:       true,
	}
	p.PKIndexCompactionL0Trigger.Init(base.mgr)

	p.PKIndexCompactionMinMergeRuns = ParamItem{
		Key:          "dataCoord.pkindex.compaction.minMergeRuns",
		Version:      "3.1.0-beta",
		DefaultValue: "4",
		Doc:          "Minimum number of consecutive runs of similar size that merge into one run.",
		Export:       true,
	}
	p.PKIndexCompactionMinMergeRuns.Init(base.mgr)

	p.PKIndexCompactionSizeRatio = ParamItem{
		Key:          "dataCoord.pkindex.compaction.sizeRatio",
		Version:      "3.1.0-beta",
		DefaultValue: "4.0",
		Doc:          "Runs merge together only when the largest is at most this many times the smallest.",
		Export:       true,
	}
	p.PKIndexCompactionSizeRatio.Init(base.mgr)

	p.PKIndexCompactionSpaceAmpRatio = ParamItem{
		Key:          "dataCoord.pkindex.compaction.spaceAmpRatio",
		Version:      "3.1.0-beta",
		DefaultValue: "1.0",
		Doc:          "All tables merge into one run when the bytes outside the oldest run reach this many times the oldest run.",
		Export:       true,
	}
	p.PKIndexCompactionSpaceAmpRatio.Init(base.mgr)

	p.PKIndexCompactionMaxInputBytes = ParamItem{
		Key:          "dataCoord.pkindex.compaction.maxInputBytes",
		Version:      "3.1.0-beta",
		DefaultValue: "8589934592",
		Doc:          "Maximum input bytes of one compaction of a flushed-table merge or a size-tiered merge, unit: byte.",
		Export:       true,
	}
	p.PKIndexCompactionMaxInputBytes.Init(base.mgr)

	p.PKIndexCompactionMaxInputTables = ParamItem{
		Key:          "dataCoord.pkindex.compaction.maxInputTables",
		Version:      "3.1.0-beta",
		DefaultValue: "64",
		Doc:          "Maximum number of flushed tables in one compaction.",
		Export:       true,
	}
	p.PKIndexCompactionMaxInputTables.Init(base.mgr)

	p.PKIndexCompactionMaxConcurrent = ParamItem{
		Key:          "dataCoord.pkindex.compaction.maxConcurrent",
		Version:      "3.1.0-beta",
		DefaultValue: "16",
		Doc:          "Maximum number of compaction tasks in flight across all vchannels.",
		Export:       true,
	}
	p.PKIndexCompactionMaxConcurrent.Init(base.mgr)

	p.PKIndexCompactionTargetFileSize = ParamItem{
		Key:          "dataCoord.pkindex.compaction.targetFileSize",
		Version:      "3.1.0-beta",
		DefaultValue: "33554432",
		Doc:          "An output table is closed when its entries reach this many bytes, unit: byte. Positive values below 1 MiB are raised to 1 MiB.",
		Export:       true,
	}
	p.PKIndexCompactionTargetFileSize.Init(base.mgr)

	p.GCScanIntervalInHour = ParamItem{
		Key:          "dataCoord.gc.scanInterval",
		Version:      "2.4.0",
		DefaultValue: "168", // hours, default 7 * 24 hours
		Doc:          "orphan file (file on oss but has not been registered on meta) on object storage garbage collection scanning interval in hours",
		Export:       true,
	}
	p.GCScanIntervalInHour.Init(base.mgr)

	p.GCSlowDownCPUUsageThreshold = ParamItem{
		Key:          "dataCoord.gc.slowDownCPUUsageThreshold",
		Version:      "2.6.0",
		DefaultValue: "0.6",
		Doc:          "The CPU usage threshold at which the garbage collection will be slowed down",
		Export:       true,
	}
	p.GCSlowDownCPUUsageThreshold.Init(base.mgr)

	// Do not set this to incredible small value, make sure this to be more than 10 minutes at least
	p.GCMissingTolerance = ParamItem{
		Key:          "dataCoord.gc.missingTolerance",
		Version:      "2.0.0",
		DefaultValue: "86400",
		Doc:          "The retention duration of the unrecorded binary log (binlog) files. Setting a reasonably large value for this parameter avoids erroneously deleting the newly created binlog files that lack metadata. Unit: second.",
		Export:       true,
	}
	p.GCMissingTolerance.Init(base.mgr)

	p.GCDropTolerance = ParamItem{
		Key:          "dataCoord.gc.dropTolerance",
		Version:      "2.0.0",
		DefaultValue: "10800",
		Doc:          "The retention duration of the binlog files of the deleted segments before they are cleared, unit: second.",
		Export:       true,
	}
	p.GCDropTolerance.Init(base.mgr)

	p.GCRemoveConcurrent = ParamItem{
		Key:          "dataCoord.gc.removeConcurrent",
		Version:      "2.3.4",
		DefaultValue: "0",
		Formatter: func(value string) string {
			num, err := strconv.Atoi(value)
			if err != nil || num == 0 {
				return strconv.Itoa(hardware.GetCPUNum())
			}
			return value
		},
		Doc:    "number of concurrent goroutines to remove dropped s3 objects",
		Export: false,
	}
	p.GCRemoveConcurrent.Init(base.mgr)

	p.SnapshotInlineV3MetadataEnabled = ParamItem{
		Key:          "dataCoord.snapshot.inlineV3MetadataEnabled",
		Version:      "3.1.0",
		DefaultValue: "false",
		Doc:          "Inline eligible StorageV3 segment metadata in snapshot metadata.json when dataCoord.index.writeSegmentIndexToManifest is enabled. Enable only after upgrading all snapshot readers.",
		Export:       true,
	}
	p.SnapshotInlineV3MetadataEnabled.Init(base.mgr)

	p.SnapshotEnableSmallSnapshotOptimize = ParamItem{
		Key:          "dataCoord.snapshot.enableSmallSnapshotOptimize",
		Version:      "3.1.0",
		DefaultValue: "false",
		Doc:          "Store eligible small snapshot metadata payloads in MetaKV instead of object storage. Enable only after all DataCoord nodes support MetaKV snapshot reads.",
		Export:       true,
	}
	p.SnapshotEnableSmallSnapshotOptimize.Init(base.mgr)

	p.SnapshotSmallSnapshotMaxBytes = ParamItem{
		Key:          "dataCoord.snapshot.smallSnapshotMaxBytes",
		Version:      "3.1.0",
		DefaultValue: "524288",
		Doc:          "Maximum serialized snapshot payload size, in bytes, eligible for MetaKV storage. Defaults to 512 KiB.",
		Formatter: func(value string) string {
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed < 0 {
				return "524288"
			}
			return strconv.FormatInt(parsed, 10)
		},
		Export: true,
	}
	p.SnapshotSmallSnapshotMaxBytes.Init(base.mgr)

	p.SnapshotSmallSnapshotMaxTotalBytes = ParamItem{
		Key:          "dataCoord.snapshot.smallSnapshotMaxTotalBytes",
		Version:      "3.1.0",
		DefaultValue: "0",
		Doc:          "Logical byte budget for MetaKV snapshot payloads. Zero means unlimited; negative, invalid, or overflowing values are treated as zero.",
		Formatter: func(value string) string {
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed < 0 {
				return "0"
			}
			return strconv.FormatInt(parsed, 10)
		},
		Export: true,
	}
	p.SnapshotSmallSnapshotMaxTotalBytes.Init(base.mgr)

	p.SnapshotMaterializeOnDescribe = ParamItem{
		Key:          "dataCoord.snapshot.materializeOnDescribe",
		Version:      "3.1.0",
		DefaultValue: "false",
		Doc:          "Publish a read-only object-storage copy when DescribeSnapshot requests a materialized location while keeping MetaKV authoritative.",
		Export:       true,
	}
	p.SnapshotMaterializeOnDescribe.Init(base.mgr)

	p.SnapshotPendingTimeout = ParamItem{
		Key:          "dataCoord.snapshot.pendingTimeout",
		Version:      "2.6.7",
		DefaultValue: "60",
		Doc:          "Timeout in minutes for pending snapshots before GC cleanup",
		Export:       true,
	}
	p.SnapshotPendingTimeout.Init(base.mgr)

	p.SnapshotRefIndexLoadInterval = ParamItem{
		Key:          "dataCoord.snapshot.refIndexLoadInterval",
		Version:      "2.6.10",
		DefaultValue: "60s",
		Doc:          "The interval for loading snapshot RefIndex from S3",
	}
	p.SnapshotRefIndexLoadInterval.Init(base.mgr)

	p.SnapshotRefIndexLoadTimeout = ParamItem{
		Key:          "dataCoord.snapshot.refIndexLoadTimeout",
		Version:      "2.6.15",
		DefaultValue: "30s",
		Doc: "Per-snapshot timeout for loading RefIndex from S3 inside the loader loop. " +
			"A single hung S3 read must not block the loader Range, otherwise no other " +
			"snapshot's RefIndex can be loaded and GC remains in fail-closed coarse block " +
			"for every collection with a snapshot, leaking storage. On timeout the RefIndex " +
			"is marked Failed and will be retried on the next loader tick.",
	}
	p.SnapshotRefIndexLoadTimeout.Init(base.mgr)

	p.SnapshotMaxCompactionProtectionSeconds = ParamItem{
		Key:          "dataCoord.snapshot.maxCompactionProtectionSeconds",
		Version:      "2.6.10",
		DefaultValue: "604800",
		Doc:          "Maximum allowed compaction protection duration in seconds (default 604800 = 7 days)",
		Export:       true,
	}
	p.SnapshotMaxCompactionProtectionSeconds.Init(base.mgr)

	p.SnapshotRestorePinTTLSeconds = ParamItem{
		Key:          "dataCoord.snapshot.restorePinTTLSeconds",
		Version:      "2.6.11",
		DefaultValue: "86400",
		Doc: "TTL (seconds) for pins claimed by snapshot restore jobs on the source snapshot. " +
			"Acts as a safety-net reaper for orphan pins left behind by crashed datacoord / " +
			"failed job creation. Default 86400 (24h) is sized well above the worst-case restore " +
			"wall time — restore copies segments by S3 object reference (no data rewrite), so even " +
			"multi-TB restores complete in minutes. Minimum enforced value is 300s — values ≤0 " +
			"(which would create permanent pins with no admin recovery API) and values below 300s " +
			"are coerced to the default.",
		Formatter: func(v string) string {
			parsed, err := strconv.ParseInt(v, 10, 64)
			if err != nil || parsed < 300 {
				return "86400"
			}
			return v
		},
		Export: false,
	}
	p.SnapshotRestorePinTTLSeconds.Init(base.mgr)

	p.SnapshotCrossBucketEndpointAllowlist = ParamItem{
		Key:          "dataCoord.snapshot.crossBucketEndpointAllowlist",
		Version:      "2.6.15",
		DefaultValue: "",
		Doc: "Comma/space separated endpoint host[:port] allowlist for snapshot " +
			"server-side cross-bucket copy with custom object storage endpoints. " +
			"Canonical cloud endpoints derived from cloud_provider and region are " +
			"allowed without this list.",
		Export:      true,
		Sensitivity: Sensitive,
	}
	p.SnapshotCrossBucketEndpointAllowlist.Init(base.mgr)

	p.SnapshotTaskSlotUsage = ParamItem{
		Key:          "dataCoord.snapshot.taskSlotUsage",
		Version:      "3.0.7",
		DefaultValue: "1",
		Doc:          "Scheduler slots per snapshot export/restore task, frozen at creation.",
		Formatter: func(v string) string {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n <= 0 {
				return "1"
			}
			return v
		},
		Export: false,
	}
	p.SnapshotTaskSlotUsage.Init(base.mgr)

	p.SnapshotExportCopyConcurrency = ParamItem{
		Key:          "dataCoord.snapshot.exportCopyConcurrency",
		Version:      "2.6.15",
		DefaultValue: "16",
		Doc:          "Deprecated: No longer used. Use dataNode.snapshot.copyConcurrencyPerCPUCore for node-wide snapshot copy concurrency.",
		Formatter: func(v string) string {
			parsed, err := strconv.Atoi(v)
			if err != nil || parsed <= 0 {
				return "16"
			}
			return v
		},
		Export: true,
	}
	p.SnapshotExportCopyConcurrency.Init(base.mgr)

	p.SnapshotExportJobTimeout = ParamItem{
		Key:          "dataCoord.snapshot.exportJobTimeout",
		Version:      "2.6.15",
		DefaultValue: "43200",
		Doc:          "Maximum lifetime in seconds for an accepted snapshot export job, including queue wait time. Default 12 hours.",
		Formatter: func(v string) string {
			parsed, err := strconv.ParseInt(v, 10, 64)
			if err != nil || parsed <= 0 {
				return "43200"
			}
			return v
		},
		Export: true,
	}
	p.SnapshotExportJobTimeout.Init(base.mgr)

	p.SnapshotExportJobRetention = ParamItem{
		Key:          "dataCoord.snapshot.exportJobRetention",
		Version:      "2.6.15",
		DefaultValue: "10800",
		Doc:          "Retention in seconds for completed or failed snapshot export jobs after pin cleanup. Default 3 hours.",
		Formatter: func(v string) string {
			parsed, err := strconv.ParseInt(v, 10, 64)
			if err != nil || parsed < 0 {
				return "10800"
			}
			return v
		},
		Export: true,
	}
	p.SnapshotExportJobRetention.Init(base.mgr)

	p.SnapshotExportMaxConcurrentJobs = ParamItem{
		Key:          "dataCoord.snapshot.exportMaxConcurrentJobs",
		Version:      "2.6.15",
		DefaultValue: "1",
		Doc:          "Maximum number of snapshot export jobs executed concurrently by DataCoord.",
		Formatter: func(v string) string {
			parsed, err := strconv.Atoi(v)
			if err != nil || parsed <= 0 {
				return "1"
			}
			return v
		},
		Export: true,
	}
	p.SnapshotExportMaxConcurrentJobs.Init(base.mgr)

	p.EnableActiveStandby = ParamItem{
		Key:          "dataCoord.enableActiveStandby",
		Version:      "2.0.0",
		DefaultValue: "false",
		Export:       true,
	}
	p.EnableActiveStandby.Init(base.mgr)

	p.GCLOBEnabled = ParamItem{
		Key:          "dataCoord.gc.lob.enabled",
		Version:      "3.0.0",
		DefaultValue: "true",
		Doc:          "Enable garbage collection for LOB (TEXT column) files",
		Export:       true,
	}
	p.GCLOBEnabled.Init(base.mgr)

	p.GCLOBSafetyWindow = ParamItem{
		Key:          "dataCoord.gc.lob.safetyWindow",
		Version:      "3.0.0",
		DefaultValue: "3600",
		Doc:          "Safety window for LOB file GC in seconds. Files older than this are eligible for deletion. Default 1 hour.",
		Export:       true,
	}
	p.GCLOBSafetyWindow.Init(base.mgr)

	p.GCLOBCheckInterval = ParamItem{
		Key:          "dataCoord.gc.lob.checkInterval",
		Version:      "3.0.0",
		DefaultValue: "1800",
		Doc:          "Interval for LOB GC check in seconds. Default 30 minutes.",
		Export:       true,
	}
	p.GCLOBCheckInterval.Init(base.mgr)

	p.MinSegmentNumRowsToEnableIndex = ParamItem{
		Key:          "indexCoord.segment.minSegmentNumRowsToEnableIndex",
		Version:      "2.0.0",
		DefaultValue: "1024",
		Doc:          "It's a threshold. When the segment num rows is less than this value, the segment will not be indexed",
		Export:       true,
	}
	p.MinSegmentNumRowsToEnableIndex.Init(base.mgr)

	p.SegmentChangeEnabled = ParamItem{
		Key:          "dataCoord.segmentChange.enabled",
		Version:      "3.0.4",
		DefaultValue: "false",
		Doc:          "Stage segment membership changes until outputs are ready for queries. Leave disabled in production until L0 and clustering compaction have bounded admission. Existing groups finish after this switch is disabled.",
		Export:       true,
	}
	p.SegmentChangeEnabled.Init(base.mgr)

	p.SegmentChangeCheckInterval = ParamItem{
		Key:          "dataCoord.segmentChange.checkInterval",
		Version:      "3.0.0",
		DefaultValue: "1",
		Export:       true,
		Doc:          "Retry interval in seconds for pending segment change publication. Notifications drive immediate checks; dataCoord.taskCheckInterval controls full reconciliation and cleanup. Requires restart.",
		Formatter: func(value string) string {
			if getAsInt64(value) < 1 {
				return "1"
			}
			return value
		},
	}
	p.SegmentChangeCheckInterval.Init(base.mgr)

	p.SegmentChangeStagingTimeout = ParamItem{
		Key:          "dataCoord.segmentChange.stagingTimeout",
		Version:      "3.0.4",
		DefaultValue: "3600",
		Doc:          "The maximum duration in seconds that eligible compaction segment change groups may wait for readiness before aborting. Import, clustering, copy and external refresh use their producer lifecycle instead.",
		Export:       true,
	}
	p.SegmentChangeStagingTimeout.Init(base.mgr)

	p.SegmentChangeGroupMaxMembers = ParamItem{
		Key:          "dataCoord.segmentChange.maxMembersPerGroup",
		Version:      "3.0.4",
		DefaultValue: "512",
		Doc:          "The maximum number of output segments one segment change group may carry before oversized task outputs are split into sequentially published subgroups.",
		Export:       true,
	}
	p.SegmentChangeGroupMaxMembers.Init(base.mgr)

	p.BindIndexNodeMode = ParamItem{
		Key:          "indexCoord.bindIndexNodeMode.enable",
		Version:      "2.0.0",
		DefaultValue: "false",
		Export:       true,
		Doc:          `Whether the coordinator binds directly to a fixed worker node by address and server ID instead of discovering workers through session registration. When true, worker session events are ignored.`,
	}
	p.BindIndexNodeMode.Init(base.mgr)

	p.IndexNodeAddress = ParamItem{
		Key:          "indexCoord.bindIndexNodeMode.address",
		Version:      "2.0.0",
		DefaultValue: "localhost:22930",
		Export:       true,
		Sensitivity:  Sensitive,
		Doc:          `Address of the worker node to bind to when indexCoord.bindIndexNodeMode.enable is true.`,
	}
	p.IndexNodeAddress.Init(base.mgr)

	p.WithCredential = ParamItem{
		Key:          "indexCoord.bindIndexNodeMode.withCred",
		Version:      "2.0.0",
		DefaultValue: "false",
		Export:       true,
		Sensitivity:  Sensitive,
		Doc:          `Whether the client created for the bound worker node uses credentials when indexCoord.bindIndexNodeMode.enable is true.`,
	}
	p.WithCredential.Init(base.mgr)

	p.IndexNodeID = ParamItem{
		Key:          "indexCoord.bindIndexNodeMode.nodeID",
		Version:      "2.0.0",
		DefaultValue: "0",
		Export:       true,
		Doc:          `Server ID of the worker node to bind to when indexCoord.bindIndexNodeMode.enable is true.`,
	}
	p.IndexNodeID.Init(base.mgr)
	p.TaskScheduleInterval = ParamItem{
		Key:          "indexCoord.scheduler.interval",
		Version:      "2.0.0",
		DefaultValue: "100",
	}
	p.TaskScheduleInterval.Init(base.mgr)

	p.MaxInProgressIndexTasks = ParamItem{
		Key:          "dataCoord.scheduler.maxInProgressIndexTasks",
		Version:      "3.1.0",
		DefaultValue: "0",
		Doc:          "Maximum number of InProgress index builds and in-flight dispatch reservations tracked by MixCoord. Non-positive values disable the limit. Lowering it does not cancel running builds.",
		Export:       true,
	}
	p.MaxInProgressIndexTasks.Init(base.mgr)

	p.TaskRetryBackoffInterval = ParamItem{
		Key:          "dataCoord.taskRetryBackoffInterval",
		Version:      "2.6.18",
		DefaultValue: "1",
		Doc: "Initial backoff in seconds before re-dispatching a task (compaction/stats/index/import) that failed on a worker; " +
			"doubles on each consecutive failure up to dataCoord.taskRetryBackoffMaxInterval. 0 disables the backoff (legacy behavior: failed tasks are re-dispatched every scheduling tick).",
		Export: true,
	}
	p.TaskRetryBackoffInterval.Init(base.mgr)

	p.TaskRetryBackoffMaxInterval = ParamItem{
		Key:          "dataCoord.taskRetryBackoffMaxInterval",
		Version:      "2.6.18",
		DefaultValue: "60",
		Doc:          "Maximum backoff in seconds between re-dispatches of a task that keeps failing on workers.",
		Export:       true,
	}
	p.TaskRetryBackoffMaxInterval.Init(base.mgr)

	p.TaskSlowThreshold = ParamItem{
		Key:          "datacoord.scheduler.taskSlowThreshold",
		Version:      "2.0.0",
		DefaultValue: "300",
	}
	p.TaskSlowThreshold.Init(base.mgr)

	p.BrokerTimeout = ParamItem{
		Key:          "dataCoord.brokerTimeout",
		Version:      "2.3.0",
		DefaultValue: "5000",
		PanicIfEmpty: true,
		Doc:          "5000ms, dataCoord broker rpc timeout",
		Export:       true,
	}
	p.BrokerTimeout.Init(base.mgr)

	p.AutoBalance = ParamItem{
		Key:          "dataCoord.autoBalance",
		Version:      "2.3.3",
		DefaultValue: "true",
		PanicIfEmpty: true,
		Doc:          "Enable auto balance",
		Export:       true,
	}
	p.AutoBalance.Init(base.mgr)

	p.CheckAutoBalanceConfigInterval = ParamItem{
		Key:          "dataCoord.checkAutoBalanceConfigInterval",
		Version:      "2.3.3",
		DefaultValue: "10",
		PanicIfEmpty: true,
		Doc:          "the interval of check auto balance config",
		Export:       true,
	}
	p.CheckAutoBalanceConfigInterval.Init(base.mgr)

	p.AutoUpgradeSegmentIndex = ParamItem{
		Key:          "dataCoord.autoUpgradeSegmentIndex",
		Version:      "2.3.4",
		DefaultValue: "false",
		PanicIfEmpty: true,
		Doc:          "whether auto upgrade segment index to index engine's version",
		Export:       true,
	}
	p.AutoUpgradeSegmentIndex.Init(base.mgr)

	p.ForceRebuildSegmentIndex = ParamItem{
		Key:          "dataCoord.forceRebuildSegmentIndex",
		Version:      "2.5.10",
		DefaultValue: "false",
		PanicIfEmpty: true,
		Doc:          "force rebuild segment index to specify index engine's version",
		Export:       true,
	}
	p.ForceRebuildSegmentIndex.Init(base.mgr)

	p.TargetVecIndexVersion = ParamItem{
		Key:          "dataCoord.targetVecIndexVersion",
		Version:      "2.5.10",
		DefaultValue: "-1",
		PanicIfEmpty: true,
		Doc: `if param forceRebuildSegmentIndex is enabled, the vector index will be rebuilt to aligned with targetVecIndexVersion.
if param forceRebuildSegmentIndex is not enabled, the newly created vector index will be aligned with the newer one of index engine's version and targetVecIndexVersion.
if param targetVecIndexVersion is not set, the default value is -1, which means no target vec index version, then the vector index will be aligned with index engine's version `,
		Export: true,
	}
	p.TargetVecIndexVersion.Init(base.mgr)

	p.ForceRebuildScalarSegmentIndex = ParamItem{
		Key:          "dataCoord.forceRebuildScalarSegmentIndex",
		Version:      "3.0.0",
		DefaultValue: "false",
		PanicIfEmpty: true,
		Doc:          "force rebuild scalar segment index to specified scalar index engine's version",
		Export:       true,
	}
	p.ForceRebuildScalarSegmentIndex.Init(base.mgr)

	p.TargetScalarIndexVersion = ParamItem{
		Key:          "dataCoord.targetScalarIndexVersion",
		Version:      "3.0.0",
		DefaultValue: "-1",
		PanicIfEmpty: true,
		Doc: `if param forceRebuildScalarSegmentIndex is enabled, the scalar index will be rebuilt to aligned with targetScalarIndexVersion.
if param forceRebuildScalarSegmentIndex is not enabled, the newly created scalar index will be aligned with the newer one of scalar index engine's version and targetScalarIndexVersion.
if param targetScalarIndexVersion is not set, the default value is -1, which means no target scalar index version, then the scalar index will be aligned with scalar index engine's version`,
		Export: true,
	}
	p.TargetScalarIndexVersion.Init(base.mgr)

	p.EnableArraySortIndex = ParamItem{
		Key:          "dataCoord.enableArraySortIndex",
		Version:      "3.1.0",
		DefaultValue: "auto",
		Export:       true,
		Doc:          "Whether ordinary ARRAY HYBRID may select STL_SORT, ordinary ARRAY may use explicit STL_SORT, and typed JSON ARRAY paths may use HYBRID or STL_SORT. auto: enable once all registered online components reach 3.1.0 and the stability window elapses; false: keep ordinary ARRAY HYBRID high cardinality on INVERTED, downgrade affected AUTOINDEX requests to INVERTED, and reject explicit ARRAY STL_SORT or JSON ARRAY HYBRID/STL_SORT; true: force enable and bypass the software-version gate.",
		VersionGateSwitcher: &VersionGateSwitcher{
			EnableAutoSwitchValue: "auto",
			PreSwitchValue:        "false",
			GateVersion:           "3.1.0",
			TargetValue:           "true",
			SwitchDelay:           time.Minute,
		},
	}
	p.EnableArraySortIndex.Init(base.mgr)

	p.SegmentFlushInterval = ParamItem{
		Key:          "dataCoord.segmentFlushInterval",
		Version:      "2.4.6",
		DefaultValue: "2",
		Doc:          "the minimal interval duration(unit: Seconds) between flushing operation on same segment",
		Export:       true,
	}
	p.SegmentFlushInterval.Init(base.mgr)

	p.FilesPerPreImportTask = ParamItem{
		Key:          "dataCoord.import.filesPerPreImportTask",
		Version:      "2.4.0",
		Doc:          "The maximum number of files allowed per pre-import task.",
		DefaultValue: "2",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.FilesPerPreImportTask.Init(base.mgr)

	p.ImportTaskRetention = ParamItem{
		Key:     "dataCoord.import.taskRetention",
		Version: "2.4.0",
		Doc: `The retention period in seconds for tasks in the Completed or Failed state.
Nothing else bounds the terminal set -- maxImportJobNum counts only jobs that are
neither Completed nor Failed -- so this value alone decides how many finished
importJob entries stay in etcd, each carrying its schema, file list and options
plus every preimport and import task under it.
The 48h default exists for BulkImport idempotency and only for it: the idempotency
window can extend beyond streaming.walBroadcaster.tombstone.maxLifetime, so a job GC'd
earlier than its tombstone lets an in-window retry resolve to a jobID that
GetImportProgress can no longer find. Keep this at >= 2x that lifetime for as long
as clients send an Idempotency-Key. Twice rather than equal because a tombstone's
age is measured from the last StreamingCoord start: every restart extends its
remaining life by up to another maxLifetime, while this retention keeps counting
from the job's own completion. Equal values hold only for a window with no restart,
which is not a property a default may assume. Raise it further if StreamingCoord
restarts more than once inside one tombstone lifetime or WAL checkpoint lag extends
tombstone retention. No fixed multiple bounds retention during a checkpoint stall.
A cluster whose clients never send an Idempotency-Key is under no such requirement
and can lower this freely; 10800 was the default before idempotency keys existed.`,
		DefaultValue: "172800",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.ImportTaskRetention.Init(base.mgr)

	p.MaxSizeInMBPerImportTask = ParamItem{
		Key:     "dataCoord.import.maxSizeInMBPerImportTask",
		Version: "2.4.0",
		Doc: "To prevent generating of small segments, we will re-group imported files. " +
			"This parameter represents the sum of file sizes in each group (each ImportTask).",
		DefaultValue: "8192",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.MaxSizeInMBPerImportTask.Init(base.mgr)

	p.ImportScheduleInterval = ParamItem{
		Key:          "dataCoord.import.scheduleInterval",
		Version:      "2.4.0",
		Doc:          "The interval for scheduling import, measured in seconds.",
		DefaultValue: "2",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.ImportScheduleInterval.Init(base.mgr)

	p.ImportCheckIntervalHigh = ParamItem{
		Key:          "dataCoord.import.checkIntervalHigh",
		Version:      "2.4.0",
		Doc:          "The interval for checking import, measured in seconds, is set to a high frequency for the import checker.",
		DefaultValue: "2",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.ImportCheckIntervalHigh.Init(base.mgr)

	p.ImportCheckIntervalLow = ParamItem{
		Key:          "dataCoord.import.checkIntervalLow",
		Version:      "2.4.0",
		Doc:          "The interval for checking import, measured in seconds, is set to a low frequency for the import checker.",
		DefaultValue: "120",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.ImportCheckIntervalLow.Init(base.mgr)

	p.MaxFilesPerImportReq = ParamItem{
		Key:          "dataCoord.import.maxImportFileNumPerReq",
		Version:      "2.4.0",
		Doc:          "The maximum number of files allowed per single import request.",
		DefaultValue: "1024",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.MaxFilesPerImportReq.Init(base.mgr)

	p.MaxImportJobNum = ParamItem{
		Key:          "dataCoord.import.maxImportJobNum",
		Version:      "2.4.14",
		Doc:          "Maximum number of import jobs that are executing or pending.",
		DefaultValue: "1024",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.MaxImportJobNum.Init(base.mgr)

	p.WaitForIndex = ParamItem{
		Key:          "dataCoord.import.waitForIndex",
		Version:      "2.4.0",
		Doc:          "Indicates whether the import operation waits for the completion of index building.",
		DefaultValue: "true",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.WaitForIndex.Init(base.mgr)

	p.ImportInReplicatingCluster = ParamItem{
		Key:          "dataCoord.import.enableInReplicatingCluster",
		Version:      "2.7.0",
		Doc:          "Whether to allow import in a replicating cluster. When enabled, only auto_commit=false imports are accepted.",
		DefaultValue: "false",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.ImportInReplicatingCluster.Init(base.mgr)

	p.EnableImportV3 = ParamItem{
		Key:     "dataCoord.import.enableImportV3",
		Version: "3.0.0",
		Doc: "One-way rollout gate for creating ImportTaskV3 jobs from new ordinary or backup import requests. " +
			"auto: switch on automatically once all online DataNodes, StreamingNodes, and DataCoords reach the " +
			"gate version and the stability window elapses; false: keep disabled (safe while any older DataNode, " +
			"StreamingNode, or potentially-active DataCoord is still online); true: force enable and bypass the " +
			"version gate (safe only once all DataNodes, StreamingNodes, and DataCoords support Import V3, such as " +
			"when upgrading from a release that already ships V3). The gate only selects the version for new " +
			"requests; persisted WAL messages and jobs always resume with their stored version. Disabling the " +
			"gate again after activation is unsupported.",
		DefaultValue: "auto",
		PanicIfEmpty: false,
		Export:       true,
		VersionGateSwitcher: &VersionGateSwitcher{
			EnableAutoSwitchValue: "auto",
			PreSwitchValue:        "false",
			GateVersion:           "3.0.7",
			TargetValue:           "true",
			SwitchDelay:           1 * time.Minute,
		},
	}
	p.EnableImportV3.Init(base.mgr)

	p.EnableL0Import = ParamItem{
		Key:     "dataCoord.import.enableL0Import",
		Version: "2.7.0",
		Doc: "Whether to allow importing L0 (delete-only) segments during a binlog/backup import. " +
			"Disabled by default because restoring L0 segments is incompatible with commit_timestamp " +
			"(two-phase-commit / replication imports), where it silently breaks delete semantics. " +
			"Fold the L0 deletes into per-segment deltalogs before restore instead; set to true only to " +
			"re-enable the legacy L0 import behavior.",
		DefaultValue: "false",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.EnableL0Import.Init(base.mgr)

	p.ImportPreAllocIDExpansionFactor = ParamItem{
		Key:          "dataCoord.import.preAllocateIDExpansionFactor",
		Version:      "2.5.13",
		DefaultValue: "10",
		Doc:          `The expansion factor for pre-allocating IDs during import.`,
	}
	p.ImportPreAllocIDExpansionFactor.Init(base.mgr)

	// ImportEnableIDRangeMsg gates the two-phase per-file ID range path: after
	// preimport reports the row counts, the primary assigns one range per file and
	// broadcasts them via the new UpdateImport V2 WAL message. It is version-gated
	// on purpose: the UpdateImport message is a new V2 type, so broadcasting it
	// while a streaming node from an older build is still online crashes that node's
	// flusher (no case for the type -> panic on WAL replay). Until the gate flips,
	// the config resolves to "false" and import stays on the legacy local-allocator
	// path, which every version understands.
	p.ImportEnableIDRangeMsg = ParamItem{
		Key:          "dataCoord.import.enableIDRangeMsg",
		Version:      "3.0.4",
		Export:       false,
		PanicIfEmpty: false,
		Doc: "Whether import assigns a per-file ID range after preimport and broadcasts it via " +
			"the UpdateImport WAL message. auto: switch on automatically once the whole cluster " +
			"(including streaming nodes) has reached the gate version and the stability window " +
			"elapses; false: always keep the legacy local-allocator path (escape hatch, and the safe " +
			"value while older streaming nodes are still online); true: force enable and bypass the " +
			"version gate (use with caution).",
		DefaultValue: "auto",
		VersionGateSwitcher: &VersionGateSwitcher{
			EnableAutoSwitchValue: "auto",
			PreSwitchValue:        "false",
			GateVersion:           "3.0.4",
			TargetValue:           "true",
			SwitchDelay:           1 * time.Minute,
		},
	}
	p.ImportEnableIDRangeMsg.Init(base.mgr)

	// ImportParquetFooterMaxSize bounds the parquet footer read that Import V3's
	// count-only preimport does to obtain an exact row count. A file declaring a
	// longer footer is rejected. Footer size tracks row_groups * columns, so raise
	// this for files written with small row groups, many columns, or untruncated
	// string statistics.
	p.ImportParquetFooterMaxSize = ParamItem{
		Key:          "dataCoord.import.parquetFooterMaxSize",
		Version:      "3.0.0",
		DefaultValue: "67108864",
		Doc: `Largest parquet footer, in bytes, that import sizing will read to obtain an exact row count.
A file declaring a longer footer is rejected at submit. Footer size tracks row_groups * columns, so
raise this for files written with small row groups, many columns, or untruncated string statistics.`,
		Export: true,
	}
	p.ImportParquetFooterMaxSize.Init(base.mgr)

	p.ImportFileNumPerSlot = ParamItem{
		Key:          "dataCoord.import.fileNumPerSlot",
		Version:      "2.5.15",
		Doc:          "The files number per slot for pre-import/import task.",
		DefaultValue: "4",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.ImportFileNumPerSlot.Init(base.mgr)

	p.ImportMemoryLimitPerSlot = ParamItem{
		Key:          "dataCoord.import.memoryLimitPerSlot",
		Version:      "2.5.15",
		Doc:          "Memory per legacy slot in MiB for snapshot and L0 pre-import/import tasks.",
		DefaultValue: "160",
		PanicIfEmpty: false,
		Export:       true,
		Formatter: func(value string) string {
			bufferSize := getAsFloat(value)
			return fmt.Sprintf("%d", int(megaBytes2Bytes(bufferSize)))
		},
	}
	p.ImportMemoryLimitPerSlot.Init(base.mgr)

	p.ImportFragmentSizeInMB = ParamItem{
		Key:          "dataCoord.import.fragmentSizeInMB",
		Version:      "3.0.0",
		Doc:          "Target size in MiB for sorted Import V3 fragments.",
		DefaultValue: "128",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.ImportFragmentSizeInMB.Init(base.mgr)
	if p.ImportFragmentSizeInMB.GetAsInt64() <= 0 {
		panic("dataCoord.import.fragmentSizeInMB must be positive")
	}

	p.FragmentMergeFanIn = ParamItem{
		Key:          "dataCoord.import.fragmentMergeFanIn",
		Version:      "3.0.0",
		Doc:          "Maximum direct merge fan-in used by ImportTaskV3. Values must be in [2,1024].",
		DefaultValue: "128",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.FragmentMergeFanIn.Init(base.mgr)
	if fanIn := p.FragmentMergeFanIn.GetAsInt(); fanIn < 2 || fanIn > 1024 {
		panic("dataCoord.import.fragmentMergeFanIn must be in [2, 1024]")
	}

	p.MaxSegmentsPerCopyTask = ParamItem{
		Key:          "dataCoord.import.maxSegmentsPerCopyTask",
		Version:      "2.5.0",
		Doc:          "Maximum segments per snapshot export or restore copy task, including TEXT snapshots; must be positive.",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.MaxSegmentsPerCopyTask.Init(base.mgr)

	p.CopySegmentCheckInterval = ParamItem{
		Key:          "dataCoord.copySegmentCheckInterval",
		Version:      "2.6.8",
		Doc:          "The interval for copy segment job checker to monitor and drive job state transitions, measured in seconds.",
		DefaultValue: "2",
		PanicIfEmpty: false,
	}
	p.CopySegmentCheckInterval.Init(base.mgr)

	p.CopySegmentTaskRetention = ParamItem{
		Key:          "dataCoord.copySegmentTaskRetention",
		Version:      "2.6.8",
		Doc:          "The retention period in seconds for copy segment jobs and tasks in Completed or Failed state.",
		DefaultValue: "10800",
		PanicIfEmpty: false,
	}
	p.CopySegmentTaskRetention.Init(base.mgr)

	p.CopySegmentJobTimeout = ParamItem{
		Key:          "dataCoord.copySegmentJobTimeout",
		Version:      "2.6.8",
		Doc:          "The timeout in seconds for copy segment jobs. Jobs exceeding this duration will be marked as failed.",
		DefaultValue: "86400",
		PanicIfEmpty: false,
	}
	p.CopySegmentJobTimeout.Init(base.mgr)

	p.ExternalCollectionCheckInterval = ParamItem{
		Key:          "dataCoord.externalCollectionCheckInterval",
		Version:      "2.6.8",
		Doc:          "The interval in seconds for external collection job checker to monitor and drive job state transitions.",
		DefaultValue: "10",
		PanicIfEmpty: false,
	}
	p.ExternalCollectionCheckInterval.Init(base.mgr)

	p.ExternalCollectionJobTimeout = ParamItem{
		Key:          "dataCoord.externalCollectionJobTimeout",
		Version:      "2.6.8",
		Doc:          "The timeout in seconds for external collection refresh jobs. Jobs exceeding this duration will be marked as failed.",
		DefaultValue: "3600",
		PanicIfEmpty: false,
	}
	p.ExternalCollectionJobTimeout.Init(base.mgr)

	p.ExternalCollectionJobRetention = ParamItem{
		Key:          "dataCoord.externalCollectionJobRetention",
		Version:      "2.6.8",
		Doc:          "The retention period in seconds for external collection jobs in Finished or Failed state before garbage collection.",
		DefaultValue: "86400",
		PanicIfEmpty: false,
	}
	p.ExternalCollectionJobRetention.Init(base.mgr)

	p.ExternalCollectionDropRatioWarn = ParamItem{
		Key:          "dataCoord.externalCollectionDropRatioWarn",
		Version:      "2.6.8",
		Doc:          "Warn if a refresh job would drop more than this ratio (0-1) of segments. Default 0.9 (90%).",
		DefaultValue: "0.9",
		PanicIfEmpty: false,
	}
	p.ExternalCollectionDropRatioWarn.Init(base.mgr)

	p.ExternalCollectionPreAllocSegments = ParamItem{
		Key:     "dataCoord.externalCollectionPreAllocSegments",
		Version: "2.6.8",
		Doc: "The number of IDs to pre-allocate for each external collection refresh task. " +
			"Each segment consumes 2 IDs (1 for segment, 1 for fake binlog logID); " +
			"milvus-table deltalogs without LogID consume additional fallback IDs.",
		DefaultValue: "500000",
		PanicIfEmpty: false,
	}
	p.ExternalCollectionPreAllocSegments.Init(base.mgr)

	p.ExternalCollectionFilesPerTask = ParamItem{
		Key:     "dataCoord.externalCollectionFilesPerTask",
		Version: "3.0.0",
		Doc: "Target number of external files per base refresh task. " +
			"Ownership closure may merge base ranges, so final tasks can contain more files.",
		DefaultValue: "10000",
		PanicIfEmpty: false,
	}
	p.ExternalCollectionFilesPerTask.Init(base.mgr)

	p.RefreshWaitForIndex = ParamItem{
		Key:     "dataCoord.externalCollection.refreshWaitForIndex",
		Version: "3.0.0",
		Doc: `Hold an external-collection refresh in progress until the collection's segments are indexed.
Off, a refresh reports Finished as soon as its data lands, so a client that queries on completion meets segments
whose indexes do not exist yet - correct, but brute-force scanned. On, the refresh applies its segments and
publishes the refreshed external source/spec exactly as before, then keeps reporting InProgress (progress 90-99
tracks the indexed fraction) until every segment is indexed. What waits is the job's completion signal, not the
data: the segments are applied and served either way. Deployments that load collections on demand per query
enable this - their queries key on refresh completion and have no warm replica to hide the unindexed window
behind. Because the job stays in progress for the whole wait, a new refresh of the same collection is refused
until it ends, exactly as during an ingest - a caller that refreshes on a fixed schedule shorter than its index
builds will start seeing "refresh job already in progress". Turning this off while jobs are waiting releases
them: each finishes as soon as it is next inspected, without waiting for its indexes. The wait is bounded by
dataCoord.externalCollectionJobTimeout, measured from the job's START like any
other refresh - so the time the ingest already spent counts against it, and a long ingest leaves the wait
correspondingly less. A job that exceeds it is marked Failed; raise that parameter if refreshes are large enough
for the wait to run out. Two things to know about a Failed refresh here: it does NOT roll back - its segments are
already the collection's contents and are being served, so re-run the refresh to try again - and a segment whose
index build failed terminally never becomes indexed (nothing retries such a build), so a refresh that hits one
waits out the full budget before failing.
Because of that, a Failed job does NOT mean "nothing happened", and the two cases are distinguishable: a job that
timed out during the index wait carries a non-zero index_wait_started_time and says so in its fail reason - its data
is applied and serving, index building continues on its own, and re-running the refresh waits again without
re-ingesting. A job that timed out before applying carries 0 and left the collection untouched.`,
		DefaultValue: "false",
		PanicIfEmpty: false,
	}
	p.RefreshWaitForIndex.Init(base.mgr)

	p.GracefulStopTimeout = ParamItem{
		Key:          "dataCoord.gracefulStopTimeout",
		Version:      "2.3.7",
		DefaultValue: strconv.Itoa(DefaultCoordGracefulStopTimeout),
		Doc:          "seconds. force stop node without graceful stop",
		Export:       true,
	}
	p.GracefulStopTimeout.Init(base.mgr)

	p.ClusteringCompactionSlotUsage = ParamItem{
		Key:          "dataCoord.slot.clusteringCompactionUsage",
		Version:      "2.4.6",
		Doc:          "slot usage of clustering compaction task, setting it to 65536 means it takes up a whole worker.",
		DefaultValue: "65535",
		PanicIfEmpty: false,
		Export:       true,
		Formatter: func(value string) string {
			slot := getAsInt(value)
			if slot < 1 {
				return "65536"
			}
			return strconv.Itoa(slot)
		},
	}
	p.ClusteringCompactionSlotUsage.Init(base.mgr)

	p.MixCompactionSlotUsage = ParamItem{
		Key:          "dataCoord.slot.mixCompactionUsage",
		Version:      "2.4.6",
		Doc:          "slot usage of mix compaction task.",
		DefaultValue: "4",
		PanicIfEmpty: false,
		Export:       true,
		Formatter: func(value string) string {
			slot := getAsInt(value)
			if slot < 1 {
				return "4"
			}
			return strconv.Itoa(slot)
		},
	}
	p.MixCompactionSlotUsage.Init(base.mgr)

	p.PKIndexCompactionSlotUsage = ParamItem{
		Key:          "dataCoord.slot.pkindexCompactionUsage",
		Version:      "3.1.0-beta",
		DefaultValue: "4",
		Doc:          "The slot usage of a primary key index compaction task.",
		Export:       true,
	}
	p.PKIndexCompactionSlotUsage.Init(base.mgr)

	p.L0DeleteCompactionSlotUsage = ParamItem{
		Key:          "dataCoord.slot.l0DeleteCompactionUsage",
		Version:      "2.4.6",
		Doc:          "slot usage of l0 compaction task.",
		DefaultValue: "8",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.L0DeleteCompactionSlotUsage.Init(base.mgr)

	p.BumpSchemaVersionCompactionSlotUsage = ParamItem{
		Key:          "dataCoord.slot.bumpSchemaVersionCompactionUsage",
		Version:      "3.0.0",
		Doc:          "slot usage of schema bump compaction task.",
		DefaultValue: "1",
		PanicIfEmpty: false,
		Export:       true,
		Formatter: func(value string) string {
			slot := getAsInt(value)
			if slot < 1 {
				return "1"
			}
			return strconv.Itoa(slot)
		},
	}
	p.BumpSchemaVersionCompactionSlotUsage.Init(base.mgr)

	p.IndexTaskSlotUsage = ParamItem{
		Key:          "dataCoord.slot.indexTaskSlotUsage",
		Version:      "2.5.8",
		Doc:          "Deprecated: unused. Vector task slots are estimated from input, build workspace and output memory.",
		DefaultValue: "64",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.IndexTaskSlotUsage.Init(base.mgr)

	p.ScalarIndexTaskSlotUsage = ParamItem{
		Key:          "dataCoord.slot.scalarIndexTaskSlotUsage",
		Version:      "2.6.8",
		Doc:          "slot usage of scalar index task per 512mb",
		DefaultValue: "16",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.ScalarIndexTaskSlotUsage.Init(base.mgr)

	p.StatsTaskSlotUsage = ParamItem{
		Key:          "dataCoord.slot.statsTaskSlotUsage",
		Version:      "2.5.8",
		Doc:          "slot usage of stats task per 512mb",
		DefaultValue: "8",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.StatsTaskSlotUsage.Init(base.mgr)

	p.AnalyzeTaskSlotUsage = ParamItem{
		Key:          "dataCoord.slot.analyzeTaskSlotUsage",
		Version:      "2.5.8",
		Doc:          "slot usage of analyze task",
		DefaultValue: "65535",
		PanicIfEmpty: false,
		Export:       true,
		Formatter: func(value string) string {
			slot := getAsInt(value)
			if slot < 1 {
				return "65536"
			}
			return strconv.Itoa(slot)
		},
	}
	p.AnalyzeTaskSlotUsage.Init(base.mgr)

	initCPU := func(item *ParamItem, key, cores, task string) {
		*item = ParamItem{
			Key:          "dataCoord.taskResource." + key,
			Version:      "3.0.1",
			DefaultValue: cores,
			Doc:          task + " CPU request in cores for DataCoord placement.",
			Export:       false,
		}
		item.Init(base.mgr)
	}
	initCPU(&p.TaskResourceVectorIndexCPU, "vectorIndexCPU", "8", "Vector index build")
	initCPU(&p.TaskResourceScalarIndexCPU, "scalarIndexCPU", "4", "Scalar or FM index build")
	initCPU(&p.TaskResourceAnalyzeCPU, "analyzeCPU", "8", "Analyze")
	initCPU(&p.TaskResourceClusteringCompactionCPU, "clusteringCompactionCPU", "8", "Clustering compaction")
	initCPU(&p.TaskResourceMixCompactionCPU, "mixCompactionCPU", "4", "Mix compaction or schema version bump")
	initCPU(&p.TaskResourceL0CompactionCPU, "l0CompactionCPU", "2", "L0 compaction")
	initCPU(&p.TaskResourceStatsCPU, "statsCPU", "8", "BM25 statistics")
	initCPU(&p.TaskResourceTextStatsCPU, "textStatsCPU", "2", "Standalone text statistics")
	initCPU(&p.TaskResourceJSONKeyStatsCPU, "jsonKeyStatsCPU", "8", "Standalone JSON key statistics")
	initCPU(&p.TaskResourceSortCPU, "sortCPU", "4", "Segment sort, including inline dictionaries")
	initCPU(&p.TaskResourcePreImportV2CPU, "preImportV2CPU", "4", "PreImport V2 scan")
	initCPU(&p.TaskResourceImportV2CPU, "importV2CPU", "8", "Import V2")
	initCPU(&p.TaskResourcePreImportV3CPU, "preImportV3CPU", "2", "PreImport V3 scan")
	initCPU(&p.TaskResourcePreImportV3MetadataCPU, "preImportV3MetadataCPU", "1", "PreImport V3 metadata read")
	initCPU(&p.TaskResourceReshardCPU, "reshardCPU", "8", "Reshard")
	initCPU(&p.TaskResourceImportV3CPU, "importV3CPU", "1", "Import V3 fragment merge")
	initCPU(&p.TaskResourceExternalRefreshCPU, "externalRefreshCPU", "1", "External collection refresh")
	initCPU(&p.TaskResourceDefaultCPU, "defaultCPU", "1", "Segment copy and fallback tasks")

	// These multipliers price admission only. DataNode sizes I/O from the
	// unscaled basis carried in the request, even when the factor changes.
	initMemoryFactor := func(item *ParamItem, key, fallback, doc string) {
		*item = ParamItem{
			Key:          "dataCoord.taskResource." + key,
			Version:      "3.0.1",
			DefaultValue: fallback,
			Doc:          doc + " memory multiplier for task admission.",
			Export:       true,
			Formatter: func(value string) string {
				factor, err := strconv.ParseFloat(value, 64)
				if err != nil || factor <= 0 || math.IsNaN(factor) || math.IsInf(factor, 0) {
					return fallback
				}
				return value
			},
		}
		item.Init(base.mgr)
	}
	initMemoryFactor(&p.TaskResourceIndexMemoryFactor, "indexMemoryFactor", "2", "Vector index field size")
	initMemoryFactor(&p.TaskResourceScalarIndexMemoryFactor, "scalarIndexMemoryFactor", "2", "Scalar index field size")
	initMemoryFactor(&p.TaskResourceFMIndexMemoryFactor, "fmIndexMemoryFactor", "1", "FM index modeled peak")
	initMemoryFactor(&p.TaskResourceStatsMemoryFactor, "statsMemoryFactor", "2", "BM25 statistics input")
	initMemoryFactor(&p.TaskResourceTextStatsMemoryFactor, "textStatsMemoryFactor", "2", "Standalone text statistics input (512 MiB minimum before scaling)")
	initMemoryFactor(&p.TaskResourceJSONKeyStatsMemoryFactor, "jsonKeyStatsMemoryFactor", "2", "Standalone JSON key statistics input (512 MiB minimum before scaling)")
	initMemoryFactor(&p.TaskResourceSortMemoryFactor, "sortMemoryFactor", "2", "Whole-segment sorting, including inline dictionaries")
	initMemoryFactor(&p.TaskResourceMergeSortMemoryFactor, "mergeSortMemoryFactor", "2", "Sorted merge")
	initMemoryFactor(&p.TaskResourceMergeSplitMemoryFactor, "mergeSplitMemoryFactor", "2", "Merge split")
	initMemoryFactor(&p.TaskResourceBumpSchemaVersionMemoryFactor, "bumpSchemaVersionMemoryFactor", "2", "Schema append or rewrite")
	initMemoryFactor(&p.TaskResourceL0CompactionMemoryFactor, "l0CompactionMemoryFactor", "2", "L0 deltas and target filters")
	initMemoryFactor(&p.TaskResourceScalarClusteringMemoryFactor, "scalarClusteringMemoryFactor", "2", "Scalar clustering over the full input")
	initMemoryFactor(&p.TaskResourceVectorClusteringMemoryFactor, "vectorClusteringMemoryFactor", "2", "Vector clustering")
	initMemoryFactor(&p.TaskResourceAnalyzeMemoryFactor, "analyzeMemoryFactor", "2", "Analyze training input")
	initMemoryFactor(&p.TaskResourcePreImportV2MemoryFactor, "preImportV2MemoryFactor", "2", "PreImport V2 scan")
	initMemoryFactor(&p.TaskResourceImportV2MemoryFactor, "importV2MemoryFactor", "3", "Import V2")
	initMemoryFactor(&p.TaskResourcePreImportV3MemoryFactor, "preImportV3MemoryFactor", "2", "PreImport V3 scan")
	initMemoryFactor(&p.TaskResourcePreImportV3MetadataMemoryFactor, "preImportV3MetadataMemoryFactor", "2", "PreImport V3 Parquet footer")
	initMemoryFactor(&p.TaskResourceReshardMemoryFactor, "reshardMemoryFactor", "3", "Reshard")
	initMemoryFactor(&p.TaskResourceImportV3MemoryFactor, "importV3MemoryFactor", "2", "Import V3 fragment merge")
	initMemoryFactor(&p.TaskResourceCopySegmentMemoryFactor, "copySegmentMemoryFactor", "1", "Segment copy reservation")
	initMemoryFactor(&p.TaskResourceExternalRefreshMemoryFactor, "externalRefreshMemoryFactor", "1", "External refresh reservation")

	p.TaskResourceMinTaskMemory = ParamItem{
		Key:          "dataCoord.taskResource.minTaskMemory",
		Version:      "3.0.1",
		DefaultValue: "64m",
		Doc:          "Minimum working set before admission multipliers and before splitting reads across rounds and streams. Fixed estimates use this as a task minimum. Write buffers use the original task size.",
		Export:       false,
	}
	p.TaskResourceMinTaskMemory.Init(base.mgr)

	p.TaskResourceCopySegmentMemory = ParamItem{
		Key:          "dataCoord.taskResource.copySegmentMemory",
		Version:      "3.0.7",
		DefaultValue: "1g",
		Doc:          "Memory budget per snapshot export or restore copy task.",
		Export:       false,
	}
	p.TaskResourceCopySegmentMemory.Init(base.mgr)

	p.TaskResourceExternalRefreshMemory = ParamItem{
		Key:          "dataCoord.taskResource.externalRefreshMemory",
		Version:      "3.0.1",
		DefaultValue: "1g",
		Doc:          "memory of a refresh external collection task; it does not scale with an input DataCoord can size, so it is a fixed budget",
		Export:       false,
	}
	p.TaskResourceExternalRefreshMemory.Init(base.mgr)

	p.EnableSortCompaction = ParamItem{
		Key:          "dataCoord.sortCompaction.enable",
		Version:      "2.5.0",
		Doc:          "enable sort compaction (deprecated: PK-lookup readiness is governed by dataCoord.segmentPKReadyPolicy; this switch now only feeds the auto fallback and sort-compaction scheduling)",
		FallbackKeys: []string{"dataCoord.statsTask.enable"},
		DefaultValue: "true",
		PanicIfEmpty: false,
		Export:       false,
		Forbidden:    true,
	}
	p.EnableSortCompaction.Init(base.mgr)

	p.SegmentPKReadyPolicy = ParamItem{
		Key:     "dataCoord.segmentPKReadyPolicy",
		Version: "3.1.0",
		Doc: `PK lookup scheduling and readiness for sealed segments.
auto (default) uses either when sort compaction is enabled and none otherwise.
either builds STL_SORT for eligible unsorted L1 segments and accepts existing sorted segments.
pk_indexed requires a persisted lookup even on eligible sorted segments.
Both lookup policies use physical ordering for unsupported schemas such as namespace collections.
sorted requires physical ordering and uses the existing sort scheduler.
none disables the PK readiness gate and keeps existing sort scheduling.`,
		DefaultValue: "auto",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.SegmentPKReadyPolicy.Init(base.mgr)

	p.TaskCheckInterval = ParamItem{
		Key:          "dataCoord.taskCheckInterval",
		Version:      "2.5.0",
		Doc:          "task check interval seconds",
		DefaultValue: "60",
		PanicIfEmpty: false,
		Export:       false,
	}
	p.TaskCheckInterval.Init(base.mgr)

	p.SortCompactionTriggerCount = ParamItem{
		Key:          "dataCoord.sortCompactionTriggerCount",
		Version:      "2.5.5",
		FallbackKeys: []string{"dataCoord.statsTaskTriggerCount"},
		Doc:          "stats task count per trigger",
		DefaultValue: "100",
		PanicIfEmpty: false,
		Export:       false,
	}
	p.SortCompactionTriggerCount.Init(base.mgr)

	p.IndexTaskPendingLimit = ParamItem{
		Key:          "dataCoord.indexTaskPendingLimit",
		Version:      "3.1.0",
		Doc:          "Pause new index builds at this many pending index tasks. Non-positive values disable the limit. Recovery and retries are never capped. Lowering the limit does not cancel existing tasks.",
		DefaultValue: "4096",
		Export:       true,
		Formatter: func(value string) string {
			if _, err := strconv.Atoi(value); err != nil {
				return p.IndexTaskPendingLimit.DefaultValue
			}
			return value
		},
	}
	p.IndexTaskPendingLimit.Init(base.mgr)

	p.StatsTaskPendingLimit = ParamItem{
		Key:          "dataCoord.statsTaskPendingLimit",
		Version:      "3.0.0",
		Doc:          "skip submitting new stats tasks when the global scheduler holds more pending tasks than this limit",
		DefaultValue: "100",
		PanicIfEmpty: false,
		Export:       false,
	}
	p.StatsTaskPendingLimit.Init(base.mgr)

	p.JSONStatsTriggerCount = ParamItem{
		Key:          "dataCoord.jsonShreddingTriggerCount",
		Version:      "2.6.5",
		Doc:          "Deprecated: JSON stats tasks are throttled by dataCoord.statsTaskPendingLimit.",
		DefaultValue: "10",
		FallbackKeys: []string{"dataCoord.jsonStatsTriggerCount"},
		PanicIfEmpty: false,
		Export:       false,
	}
	p.JSONStatsTriggerCount.Init(base.mgr)

	p.JSONStatsTriggerInterval = ParamItem{
		Key:          "dataCoord.jsonShreddingTriggerInterval",
		Version:      "2.6.5",
		Doc:          "Deprecated: JSON stats tasks now run on dataCoord.taskCheckInterval.",
		DefaultValue: "10",
		FallbackKeys: []string{"dataCoord.jsonStatsTriggerInterval"},
		PanicIfEmpty: false,
		Export:       false,
	}
	p.JSONStatsTriggerInterval.Init(base.mgr)

	p.RequestTimeoutSeconds = ParamItem{
		Key:          "dataCoord.requestTimeoutSeconds",
		Version:      "2.5.5",
		Doc:          "request timeout interval",
		DefaultValue: "600",
		PanicIfEmpty: false,
		Export:       false,
	}
	p.RequestTimeoutSeconds.Init(base.mgr)

	p.JSONStatsMaxShreddingColumns = ParamItem{
		Key:          "dataCoord.jsonShreddingMaxColumns",
		Version:      "2.6.5",
		DefaultValue: "1024",
		Doc:          "the max number of columns to shred",
		Export:       true,
		FallbackKeys: []string{"dataCoord.jsonStatsMaxShreddingColumns"},
		Formatter: func(value string) string {
			v := getAsInt(value)
			if v > 10000 {
				return "10000"
			}
			return strconv.Itoa(v)
		},
	}
	p.JSONStatsMaxShreddingColumns.Init(base.mgr)

	p.JSONStatsShreddingRatioThreshold = ParamItem{
		Key:          "dataCoord.jsonShreddingRatioThreshold",
		Version:      "2.6.5",
		DefaultValue: "0.3",
		Doc:          "the ratio threshold to shred",
		FallbackKeys: []string{"dataCoord.jsonStatsShreddingRatioThreshold"},
		Export:       true,
	}
	p.JSONStatsShreddingRatioThreshold.Init(base.mgr)

	const defaultJSONStatsWriteBatchSize = "81920"
	p.JSONStatsWriteBatchSize = ParamItem{
		Key:          "dataCoord.jsonShreddingWriteBatchSize",
		Version:      "2.6.5",
		DefaultValue: defaultJSONStatsWriteBatchSize,
		Doc:          "the batch size to write; values must be positive, otherwise the default is used",
		FallbackKeys: []string{"dataCoord.jsonStatsWriteBatchSize"},
		Export:       true,
		Formatter: func(value string) string {
			batchSize, err := strconv.ParseInt(value, 10, 64)
			if err != nil || batchSize <= 0 {
				return defaultJSONStatsWriteBatchSize
			}
			return value
		},
	}
	p.JSONStatsWriteBatchSize.Init(base.mgr)
}

// /////////////////////////////////////////////////////////////////////////////
// --- datanode ---
type dataNodeConfig struct {
	PKIndexCompactionTerminalTaskTTL ParamItem `refreshable:"false"`
	PKIndexCompactionParallelism     ParamItem `refreshable:"false"`
	PKIndexCompactionDiskMargin      ParamItem `refreshable:"false"`

	FlowGraphMaxQueueLength           ParamItem `refreshable:"false"`
	FlowGraphMaxParallelism           ParamItem `refreshable:"false"`
	MaxParallelSyncTaskNum            ParamItem `refreshable:"false"`
	MaxParallelSyncMgrTasksPerCPUCore ParamItem `refreshable:"true"`

	// skip mode
	FlowGraphSkipModeEnable   ParamItem `refreshable:"true"`
	FlowGraphSkipModeSkipNum  ParamItem `refreshable:"true"`
	FlowGraphSkipModeColdTime ParamItem `refreshable:"true"`

	// segment
	FlushInsertBufferSize  ParamItem `refreshable:"true"`
	FlushDeleteBufferBytes ParamItem `refreshable:"true"`
	BinLogMaxSize          ParamItem `refreshable:"true"`
	SyncPeriod             ParamItem `refreshable:"true"`

	// watchEvent
	WatchEventTicklerInterval ParamItem `refreshable:"false"`

	// io concurrency to add segment
	IOConcurrency ParamItem `refreshable:"false"`

	// Concurrency to handle compaction file read
	FileReadConcurrency ParamItem `refreshable:"false"`

	// memory management
	MemoryForceSyncEnable     ParamItem `refreshable:"true"`
	MemoryForceSyncSegmentNum ParamItem `refreshable:"true"`
	MemoryCheckInterval       ParamItem `refreshable:"true"`
	MemoryForceSyncWatermark  ParamItem `refreshable:"true"`

	// DataNode send timetick interval per collection
	DataNodeTimeTickInterval ParamItem `refreshable:"false"`

	// Skip BF
	SkipBFStatsLoad ParamItem `refreshable:"true"`

	// channel
	ChannelWorkPoolSize ParamItem `refreshable:"true"`

	// import
	ImportConcurrencyPerCPUCore       ParamItem `refreshable:"true"`
	MaxImportFileSizeInGB             ParamItem `refreshable:"true"`
	ImportDeleteBufferSize            ParamItem `refreshable:"true"`
	ImportMemoryLimitPercentage       ParamItem `refreshable:"true"`
	ImportMaxWriteRetryAttempts       ParamItem `refreshable:"true"`
	ImportWriteRetryInitialInterval   ParamItem `refreshable:"true"`
	ImportWriteRetryMaxInterval       ParamItem `refreshable:"true"`
	ImportCopyObjectTimeout           ParamItem `refreshable:"true"`
	SnapshotCopyConcurrencyPerCPUCore ParamItem `refreshable:"false"`

	// Compaction
	UseMergeSort              ParamItem `refreshable:"true"`
	MaxSegmentMergeSort       ParamItem `refreshable:"true"`
	MaxCompactionConcurrency  ParamItem `refreshable:"true"`
	SortReadConcurrency       ParamItem `refreshable:"true"`
	LOBHoleRatioThreshold     ParamItem `refreshable:"true"`
	EnableDeferredBloomFilter ParamItem `refreshable:"true"`

	// TEXT column compaction configurations
	TextInlineThreshold     ParamItem `refreshable:"true"`
	TextMaxLobFileBytes     ParamItem `refreshable:"true"`
	TextFlushThresholdBytes ParamItem `refreshable:"true"`

	GracefulStopTimeout ParamItem `refreshable:"true"`

	// slot
	SlotCap ParamItem `refreshable:"true"`

	// clustering compaction
	ClusteringCompactionWorkerPoolSize ParamItem `refreshable:"true"`

	BloomFilterApplyParallelFactor ParamItem `refreshable:"true"`

	StorageFormat  ParamItem `refreshable:"false"`
	DeltalogFormat ParamItem `refreshable:"false"`

	// index services config
	BuildParallel                  ParamItem `refreshable:"false"`
	MaxVecIndexBuildConcurrency    ParamItem `refreshable:"true"`
	JSONStatsBuildMaxWorkers       ParamItem `refreshable:"true"`
	JSONStatsBuildMaxInflightBytes ParamItem `refreshable:"true"`

	WorkerSlotUnit      ParamItem `refreshable:"true"`
	StandaloneSlotRatio ParamItem `refreshable:"false"`

	// external collection
	ExternalCollectionTargetRowsPerSegment          ParamItem `refreshable:"true"`
	ExternalCollectionPaimonMaxDataSplitsPerSegment ParamItem `refreshable:"true"`
}

func (p *dataNodeConfig) init(base *BaseTable) {
	p.PKIndexCompactionTerminalTaskTTL = ParamItem{
		Key:          "dataNode.pkindex.compaction.terminalTaskTTL",
		Version:      "3.1.0-beta",
		DefaultValue: "600",
		Doc:          "A finished or failed compaction task that no coordinator queried for this time is deleted, unit: second.",
		Export:       true,
	}
	p.PKIndexCompactionTerminalTaskTTL.Init(base.mgr)

	p.PKIndexCompactionParallelism = ParamItem{
		Key:          "dataNode.pkindex.compaction.parallelism",
		Version:      "3.1.0-beta",
		DefaultValue: "4",
		Doc:          "Maximum number of compaction tasks that run at once on one node.",
		Export:       true,
	}
	p.PKIndexCompactionParallelism.Init(base.mgr)

	p.PKIndexCompactionDiskMargin = ParamItem{
		Key:          "dataNode.pkindex.compaction.diskMargin",
		Version:      "3.1.0-beta",
		DefaultValue: "1073741824",
		Doc:          "A task is accepted only when the free local disk covers twice its input bytes plus this margin, unit: byte.",
		Export:       true,
	}
	p.PKIndexCompactionDiskMargin.Init(base.mgr)

	p.FlowGraphMaxQueueLength = ParamItem{
		Key:          "dataNode.dataSync.flowGraph.maxQueueLength",
		Version:      "2.0.0",
		DefaultValue: "16",
		Doc:          "Maximum length of task queue in flowgraph",
		Export:       true,
	}
	p.FlowGraphMaxQueueLength.Init(base.mgr)

	p.FlowGraphMaxParallelism = ParamItem{
		Key:          "dataNode.dataSync.flowGraph.maxParallelism",
		Version:      "2.0.0",
		DefaultValue: "1024",
		Doc:          "Maximum number of tasks executed in parallel in the flowgraph",
		Export:       true,
	}
	p.FlowGraphMaxParallelism.Init(base.mgr)

	p.FlowGraphSkipModeEnable = ParamItem{
		Key:          "dataNode.dataSync.skipMode.enable",
		Version:      "2.3.4",
		DefaultValue: "true",
		PanicIfEmpty: false,
		Doc:          "Support skip some timetick message to reduce CPU usage",
		Export:       true,
	}
	p.FlowGraphSkipModeEnable.Init(base.mgr)

	p.FlowGraphSkipModeSkipNum = ParamItem{
		Key:          "dataNode.dataSync.skipMode.skipNum",
		Version:      "2.3.4",
		DefaultValue: "4",
		PanicIfEmpty: false,
		Doc:          "Consume one for every n records skipped",
		Export:       true,
	}
	p.FlowGraphSkipModeSkipNum.Init(base.mgr)

	p.FlowGraphSkipModeColdTime = ParamItem{
		Key:          "dataNode.dataSync.skipMode.coldTime",
		Version:      "2.3.4",
		DefaultValue: "60",
		PanicIfEmpty: false,
		Doc:          "Turn on skip mode after there are only timetick msg for x seconds",
		Export:       true,
	}
	p.FlowGraphSkipModeColdTime.Init(base.mgr)

	p.MaxParallelSyncTaskNum = ParamItem{
		Key:          "dataNode.dataSync.maxParallelSyncTaskNum",
		Version:      "2.3.0",
		DefaultValue: "6",
		Doc:          "deprecated, legacy flush manager max conurrency number",
		Export:       false,
	}
	p.MaxParallelSyncTaskNum.Init(base.mgr)

	p.MaxParallelSyncMgrTasksPerCPUCore = ParamItem{
		Key:          "dataNode.dataSync.maxParallelSyncMgrTasksPerCPUCore",
		Version:      "2.3.4",
		DefaultValue: "16",
		Doc:          "The max concurrent sync task number of datanode sync mgr per CPU core",
		Formatter: func(v string) string {
			concurrency := getAsInt(v)
			if concurrency < 1 {
				mlog.Warn(context.TODO(), "positive parallel task number, reset to default 16", mlog.String("value", v))
				return "16" // MaxParallelSyncMgrTasksPerCPUCore must >= 1
			}
			return strconv.FormatInt(int64(concurrency), 10)
		},
		Export: true,
	}
	p.MaxParallelSyncMgrTasksPerCPUCore.Init(base.mgr)

	p.FlushInsertBufferSize = ParamItem{
		Key:          "dataNode.segment.insertBufSize",
		Version:      "2.0.0",
		FallbackKeys: []string{"DATA_NODE_IBUFSIZE"},
		DefaultValue: "16777216",
		PanicIfEmpty: true,
		Doc: `The maximum size of each binlog file in a segment buffered in memory. Binlog files whose size exceeds this value are then flushed to MinIO or S3 service.
Unit: Byte
Setting this parameter too small causes the system to store a small amount of data too frequently. Setting it too large increases the system's demand for memory.`,
		Export: true,
	}
	p.FlushInsertBufferSize.Init(base.mgr)

	p.MemoryForceSyncEnable = ParamItem{
		Key:          "dataNode.memory.forceSyncEnable",
		Version:      "2.2.4",
		DefaultValue: "true",
		Doc:          "Set true to force sync if memory usage is too high",
		Export:       true,
	}
	p.MemoryForceSyncEnable.Init(base.mgr)

	p.MemoryForceSyncSegmentNum = ParamItem{
		Key:          "dataNode.memory.forceSyncSegmentNum",
		Version:      "2.2.4",
		DefaultValue: "1",
		Doc:          "number of segments to sync, segments with top largest buffer will be synced.",
		Export:       true,
	}
	p.MemoryForceSyncSegmentNum.Init(base.mgr)

	p.MemoryCheckInterval = ParamItem{
		Key:          "dataNode.memory.checkInterval",
		Version:      "2.4.0",
		DefaultValue: "3000", // milliseconds
		Doc:          "the interal to check datanode memory usage, in milliseconds",
		Export:       true,
	}
	p.MemoryCheckInterval.Init(base.mgr)

	if os.Getenv(metricsinfo.DeployModeEnvKey) == metricsinfo.StandaloneDeployMode {
		p.MemoryForceSyncWatermark = ParamItem{
			Key:          "dataNode.memory.forceSyncWatermark",
			Version:      "2.4.0",
			DefaultValue: "0.2",
			Doc:          "memory watermark for standalone, upon reaching this watermark, segments will be synced.",
			Export:       true,
		}
	} else {
		mlog.Info(context.TODO(), "DeployModeEnv is not set, use default", mlog.Float64("default", 0.5))
		p.MemoryForceSyncWatermark = ParamItem{
			Key:          "dataNode.memory.forceSyncWatermark",
			Version:      "2.4.0",
			DefaultValue: "0.5",
			Doc:          "memory watermark for standalone, upon reaching this watermark, segments will be synced.",
			Export:       true,
		}
	}
	p.MemoryForceSyncWatermark.Init(base.mgr)

	p.FlushDeleteBufferBytes = ParamItem{
		Key:          "dataNode.segment.deleteBufBytes",
		Version:      "2.0.0",
		DefaultValue: "16777216",
		Doc:          "Max buffer size in bytes to flush del for a single channel, default as 16MB",
		Export:       true,
	}
	p.FlushDeleteBufferBytes.Init(base.mgr)

	p.BinLogMaxSize = ParamItem{
		Key:          "dataNode.segment.binlog.maxsize",
		Version:      "2.0.0",
		DefaultValue: "67108864",
	}
	p.BinLogMaxSize.Init(base.mgr)

	p.SyncPeriod = ParamItem{
		Key:          "dataNode.segment.syncPeriod",
		Version:      "2.0.0",
		DefaultValue: "600",
		Doc:          "The period to sync segments if buffer is not empty.",
		Export:       true,
	}
	p.SyncPeriod.Init(base.mgr)

	p.WatchEventTicklerInterval = ParamItem{
		Key:          "dataNode.segment.watchEventTicklerInterval",
		Version:      "2.2.3",
		DefaultValue: "15",
	}
	p.WatchEventTicklerInterval.Init(base.mgr)

	p.IOConcurrency = ParamItem{
		Key:          "dataNode.dataSync.ioConcurrency",
		Version:      "2.0.0",
		DefaultValue: "0",
		Doc:          "Concurrency of the datanode object-storage I/O pool (download/upload for compaction and stats tasks). 0 or negative means auto (CPU*2).",
		Export:       true,
	}
	p.IOConcurrency.Init(base.mgr)

	p.FileReadConcurrency = ParamItem{
		Key:          "dataNode.multiRead.concurrency",
		Version:      "2.0.0",
		DefaultValue: "16",
	}
	p.FileReadConcurrency.Init(base.mgr)

	p.DataNodeTimeTickInterval = ParamItem{
		Key:          "dataNode.timetick.interval",
		Version:      "2.2.5",
		PanicIfEmpty: false,
		DefaultValue: "500",
		Export:       true,
	}
	p.DataNodeTimeTickInterval.Init(base.mgr)

	p.SkipBFStatsLoad = ParamItem{
		Key:          "dataNode.skip.BFStats.Load",
		Version:      "2.2.5",
		PanicIfEmpty: false,
		DefaultValue: "true",
		Forbidden:    true, // The SkipBFStatsLoad is a static config that not allow dynamic refresh.
	}
	p.SkipBFStatsLoad.Init(base.mgr)

	p.ChannelWorkPoolSize = ParamItem{
		Key:          "dataNode.channel.workPoolSize",
		Version:      "2.3.2",
		PanicIfEmpty: false,
		DefaultValue: "-1",
		Doc: `specify the size of global work pool of all channels
if this parameter <= 0, will set it as the maximum number of CPUs that can be executing
suggest to set it bigger on large collection numbers to avoid blocking`,
		Export: true,
	}
	p.ChannelWorkPoolSize.Init(base.mgr)

	p.ImportConcurrencyPerCPUCore = ParamItem{
		Key:          "dataNode.import.concurrencyPerCPUCore",
		Version:      "2.4.0",
		Doc:          "The execution concurrency unit for import/pre-import tasks per CPU core.",
		DefaultValue: "4",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.ImportConcurrencyPerCPUCore.Init(base.mgr)

	p.MaxImportFileSizeInGB = ParamItem{
		Key:          "dataNode.import.maxImportFileSizeInGB",
		Version:      "2.4.0",
		Doc:          "The maximum file size (in GB) for an import file, where an import file refers to either a Row-Based file or a set of Column-Based files.",
		DefaultValue: "16",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.MaxImportFileSizeInGB.Init(base.mgr)

	p.ImportDeleteBufferSize = ParamItem{
		Key:          "dataNode.import.readDeleteBufferSizeInMB",
		Version:      "2.5.14",
		Doc:          "The delete memory budget (in MB) used for legacy L0 import slot estimation and typed snapshot delete maps. Shared-L0 snapshot tasks use bounded delete batches and pool the per-reader delete allowances for bitmaps in both phases; admission also reserves row buffers and requires an import memory allowance greater than twice this budget.",
		DefaultValue: "128",
		Formatter: func(v string) string {
			bufferSize := getAsFloat(v)
			return fmt.Sprintf("%d", int(megaBytes2Bytes(bufferSize)))
		},
		PanicIfEmpty: false,
		Export:       true,
	}
	p.ImportDeleteBufferSize.Init(base.mgr)

	p.ImportMemoryLimitPercentage = ParamItem{
		Key:          "dataNode.import.memoryLimitPercentage",
		Version:      "2.5.15",
		Doc:          "Memory allowance for snapshot readers and their resident delete maps, as a percentage of node memory.",
		DefaultValue: "10",
		PanicIfEmpty: false,
		Export:       true,
		Formatter: func(v string) string {
			percentage := getAsFloat(v)
			if percentage <= 0 || percentage > 100 {
				mlog.Warn(context.TODO(), "invalid import memory limit percentage, using default 10%")
				return "10"
			}
			return fmt.Sprintf("%f", percentage)
		},
	}
	p.ImportMemoryLimitPercentage.Init(base.mgr)

	p.ImportMaxWriteRetryAttempts = ParamItem{
		Key:          "dataNode.import.maxWriteRetryAttempts",
		Version:      "2.6.9",
		Doc:          "The maximum number of write retry attempts. 0 means unlimited.",
		DefaultValue: "0",
	}
	p.ImportMaxWriteRetryAttempts.Init(base.mgr)

	p.ImportWriteRetryInitialInterval = ParamItem{
		Key:     "dataNode.import.writeRetryInitialInterval",
		Version: "2.6.9",
		Doc: `Initial backoff interval in seconds for import write retry. Must be a positive integer;
a non-positive or unparseable value falls back to the default.`,
		DefaultValue: "1",
		Export:       true,
		Formatter: func(v string) string {
			interval := getAsInt(v)
			if interval <= 0 {
				mlog.Warn(context.TODO(), "invalid import write retry initial interval, using default 1s")
				return "1"
			}
			return strconv.Itoa(interval)
		},
	}
	p.ImportWriteRetryInitialInterval.Init(base.mgr)

	p.ImportWriteRetryMaxInterval = ParamItem{
		Key:     "dataNode.import.writeRetryMaxInterval",
		Version: "2.6.9",
		Doc: `Maximum backoff interval in seconds for import write retry. Must be a positive integer;
a non-positive or unparseable value falls back to the default. Set it to at least twice
writeRetryInitialInterval, otherwise the effective cap is raised to twice the initial interval.`,
		DefaultValue: "60",
		Export:       true,
		Formatter: func(v string) string {
			interval := getAsInt(v)
			if interval <= 0 {
				mlog.Warn(context.TODO(), "invalid import write retry max interval, using default 60s")
				return "60"
			}
			return strconv.Itoa(interval)
		},
	}
	p.ImportWriteRetryMaxInterval.Init(base.mgr)

	p.ImportCopyObjectTimeout = ParamItem{
		Key:          "dataNode.import.copyObjectTimeout",
		Version:      "2.7.0",
		Doc:          "Timeout in seconds for copying one object during snapshot restore, including retries.",
		DefaultValue: "3600",
		PanicIfEmpty: false,
		Export:       true,
		Formatter: func(value string) string {
			if getAsInt(value) <= 0 {
				return "3600"
			}
			return value
		},
	}
	p.ImportCopyObjectTimeout.Init(base.mgr)

	p.SnapshotCopyConcurrencyPerCPUCore = ParamItem{
		Key:          "dataNode.snapshot.copyConcurrencyPerCPUCore",
		Version:      "3.0.7",
		DefaultValue: "8",
		Doc:          "Node-wide concurrent snapshot export/restore copy permits per CPU core.",
		Formatter: func(v string) string {
			n, err := strconv.ParseInt(v, 10, 32)
			if err != nil || n <= 0 {
				return "8"
			}
			return v
		},
		Export: false,
	}
	p.SnapshotCopyConcurrencyPerCPUCore.Init(base.mgr)

	p.UseMergeSort = ParamItem{
		Key:          "dataNode.compaction.useMergeSort",
		Version:      "2.5.0",
		Doc:          "Whether to enable mergeSort mode when performing mixCompaction.",
		DefaultValue: "true",
		// Enable by default start from 2.6.0
		Export: true,
	}
	p.UseMergeSort.Init(base.mgr)

	p.MaxSegmentMergeSort = ParamItem{
		Key:          "dataNode.compaction.maxSegmentMergeSort",
		Version:      "2.5.0",
		Doc:          "The maximum number of segments to be merged in mergeSort mode.",
		DefaultValue: "30",
		Export:       true,
	}
	p.MaxSegmentMergeSort.Init(base.mgr)

	p.LOBHoleRatioThreshold = ParamItem{
		Key:          "dataNode.compaction.lobHoleRatioThreshold",
		Version:      "3.0.0",
		Doc:          "The hole ratio threshold for TEXT column compaction. If hole_ratio >= threshold, rewrite LOB files; otherwise reuse existing LOB files.",
		DefaultValue: "0.3",
		Export:       true,
	}
	p.LOBHoleRatioThreshold.Init(base.mgr)

	p.EnableDeferredBloomFilter = ParamItem{
		Key:          "dataNode.compaction.enableDeferredBloomFilter",
		Version:      "3.0.0",
		DefaultValue: "true",
		Doc:          "DataCoord reads this flag and passes it to DataNode via plan.JsonParams to size blocked Bloom filters from the rows written by Mix, Sort, and BumpSchemaVersion compactions.",
	}
	p.EnableDeferredBloomFilter.Init(base.mgr)

	p.TextInlineThreshold = ParamItem{
		Key:          "dataNode.text.inlineThreshold",
		Version:      "3.0.0",
		Doc:          "TEXT values smaller than this threshold (in bytes) are stored inline instead of in LOB files.",
		DefaultValue: "65536",
		Export:       true,
	}
	p.TextInlineThreshold.Init(base.mgr)

	p.TextMaxLobFileBytes = ParamItem{
		Key:          "dataNode.text.maxLobFileBytes",
		Version:      "3.0.0",
		Doc:          "Maximum size of a single LOB file for TEXT column storage (in bytes).",
		DefaultValue: "67108864", // 64MB
		Export:       true,
	}
	p.TextMaxLobFileBytes.Init(base.mgr)

	p.TextFlushThresholdBytes = ParamItem{
		Key:          "dataNode.text.flushThresholdBytes",
		Version:      "3.0.0",
		Doc:          "Flush threshold for TEXT column writer buffer (in bytes).",
		DefaultValue: "16777216", // 16MB
		Export:       true,
	}
	p.TextFlushThresholdBytes.Init(base.mgr)

	p.MaxCompactionConcurrency = ParamItem{
		Key:          "dataNode.compaction.maxConcurrency",
		Version:      "2.6.0",
		Doc:          "The maximum number of compaction tasks that can run concurrently on a datanode",
		DefaultValue: "10",
		Export:       false,
	}
	p.MaxCompactionConcurrency.Init(base.mgr)

	p.SortReadConcurrency = ParamItem{
		Key:     "dataNode.compaction.sortReadConcurrency",
		Version: "3.0.2",
		Doc: "Concurrent packed chunks for binlog-based sort. Readers share one read batch. " +
			"1 reads serially. Non-positive values use the CPU count capped at 8. Manifest readers use storage concurrency.",
		DefaultValue: "0",
		Formatter: func(v string) string {
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				return strconv.Itoa(min(hardware.GetCPUNum(), defaultSortReadConcurrencyCap))
			}
			return v
		},
		Export: false,
	}
	p.SortReadConcurrency.Init(base.mgr)

	p.GracefulStopTimeout = ParamItem{
		Key:          "dataNode.gracefulStopTimeout",
		Version:      "2.3.7",
		DefaultValue: strconv.Itoa(DefaultGracefulStopTimeout),
		Doc:          "seconds. force stop node without graceful stop",
		Export:       true,
	}
	p.GracefulStopTimeout.Init(base.mgr)

	p.SlotCap = ParamItem{
		Key:          "dataNode.slot.slotCap",
		Version:      "2.4.2",
		DefaultValue: "16",
		Doc:          "The maximum number of tasks(e.g. compaction, importing) allowed to run concurrently on a datanode",
		Export:       true,
	}
	p.SlotCap.Init(base.mgr)

	p.ClusteringCompactionWorkerPoolSize = ParamItem{
		Key:          "dataNode.clusteringCompaction.workPoolSize",
		Version:      "2.4.6",
		Doc:          "worker pool size for one clustering compaction job.",
		DefaultValue: "8",
		PanicIfEmpty: false,
		Export:       true,
	}
	p.ClusteringCompactionWorkerPoolSize.Init(base.mgr)

	p.BloomFilterApplyParallelFactor = ParamItem{
		Key:          "dataNode.bloomFilterApplyParallelFactor",
		FallbackKeys: []string{"datanode.bloomFilterApplyBatchSize"},
		Version:      "2.4.5",
		DefaultValue: "2",
		Doc:          "parallel factor when to apply pk to bloom filter, default to 2*CPU_CORE_NUM",
		Export:       true,
	}
	p.BloomFilterApplyParallelFactor.Init(base.mgr)

	p.StorageFormat = ParamItem{
		Key:          "dataNode.storage.format",
		Version:      "3.0.0",
		DefaultValue: "parquet",
		Doc:          "storage format for insert data, options: [parquet, vortex]",
		Export:       true,
	}
	p.StorageFormat.Init(base.mgr)

	p.DeltalogFormat = ParamItem{
		Key:          "dataNode.storage.deltalog",
		Version:      "2.5.0",
		DefaultValue: "json",
		Doc:          "deltalog format, options: [json, parquet]",
		Export:       true,
	}
	p.DeltalogFormat.Init(base.mgr)

	p.BuildParallel = ParamItem{
		Key:          "indexNode.scheduler.buildParallel",
		Version:      "2.0.0",
		DefaultValue: "1",
		Export:       true,
		Doc: `Parallel factor for index build tasks on the worker node. A node's slot capacity reported
to the coordinator is multiplied by this value, so it determines how many index build tasks
the coordinator assigns to the node in parallel. Values below 1 are treated as 1.`,
	}
	p.BuildParallel.Init(base.mgr)

	p.MaxVecIndexBuildConcurrency = ParamItem{
		Key:          "dataNode.index.maxVecIndexBuildConcurrency",
		Version:      "2.6.9",
		DefaultValue: "4",
		Export:       false,
	}
	p.MaxVecIndexBuildConcurrency.Init(base.mgr)

	p.JSONStatsBuildMaxWorkers = ParamItem{
		Key:          "dataNode.jsonStats.parallelBuild.maxWorkers",
		Version:      "3.0.1",
		DefaultValue: "8",
		Doc:          "Maximum number of process-wide JSON Stats Build workers. The effective value is capped by the cgroup-aware CPU count. Values less than or equal to 0 use the safe automatic limit min(CPU, 8).",
		Export:       true,
	}
	p.JSONStatsBuildMaxWorkers.Init(base.mgr)

	p.JSONStatsBuildMaxInflightBytes = ParamItem{
		Key:          "dataNode.jsonStats.parallelBuild.maxInflightBytes",
		Version:      "3.0.1",
		DefaultValue: strconv.Itoa(DefaultJSONStatsBuildMaxInflightBytes),
		Doc: `Process-wide transient memory budget in bytes for materialized JSON Stats Build chunks. ` +
			`The budget is shared by concurrent builds. Lower values reduce peak memory at the cost of ` +
			`parallelism. A chunk larger than the budget is allowed to run exclusively to guarantee ` +
			`progress. Set to 0 to disable the limit.`,
		Export: true,
		Formatter: func(v string) string {
			value, err := strconv.ParseInt(v, 10, 64)
			if err != nil || value < 0 {
				mlog.Warn(context.TODO(), "dataNode.jsonStats.parallelBuild.maxInflightBytes must be non-negative, using default",
					mlog.String("configured", v),
					mlog.Int64("default", DefaultJSONStatsBuildMaxInflightBytes))
				return strconv.Itoa(DefaultJSONStatsBuildMaxInflightBytes)
			}
			return v
		},
	}
	p.JSONStatsBuildMaxInflightBytes.Init(base.mgr)

	p.WorkerSlotUnit = ParamItem{
		Key:          "dataNode.workerSlotUnit",
		Version:      "2.5.7",
		DefaultValue: "16",
		Doc:          "Indicates how many slots each worker occupies per 2c8g",
	}
	p.WorkerSlotUnit.Init(base.mgr)

	p.StandaloneSlotRatio = ParamItem{
		Key:          "dataNode.standaloneSlotFactor",
		Version:      "2.5.14",
		DefaultValue: "0.25",
		Doc:          "Offline task slot ratio in standalone mode",
	}
	p.StandaloneSlotRatio.Init(base.mgr)

	p.ExternalCollectionTargetRowsPerSegment = ParamItem{
		Key:          "dataNode.externalCollection.targetRowsPerSegment",
		Version:      "3.0.0",
		DefaultValue: "1000000",
		Doc:          "Target number of rows per segment for external collections",
		Export:       false,
	}
	p.ExternalCollectionTargetRowsPerSegment.Init(base.mgr)

	p.ExternalCollectionPaimonMaxDataSplitsPerSegment = ParamItem{
		Key:          "dataNode.externalCollection.paimon.maxDataSplitsPerSegment",
		Version:      "3.0.0",
		DefaultValue: "64",
		Doc:          "Maximum number of Paimon DataSplits packed into one external collection segment",
		Export:       false,
	}
	p.ExternalCollectionPaimonMaxDataSplitsPerSegment.Init(base.mgr)
}

type streamingConfig struct {
	SchemaCacheTTL                                   ParamItem `refreshable:"false"`
	QueryViewLiveEventDispatchConcurrencyPerPChannel ParamItem `refreshable:"true"`

	// primary resource group
	PrimaryResourceGroup ParamItem `refreshable:"true"`

	// strict resource group isolation mode for streaming query node assignment
	StrictResourceGroupIsolationEnabled ParamItem `refreshable:"true"`

	// scanner
	WALScannerPauseConsumption ParamItem `refreshable:"true"`

	// balancer
	WALBalancerTriggerInterval        ParamItem `refreshable:"true"`
	WALBalancerBackoffInitialInterval ParamItem `refreshable:"true"`
	WALBalancerBackoffMultiplier      ParamItem `refreshable:"true"`
	WALBalancerBackoffMaxInterval     ParamItem `refreshable:"true"`
	WALBalancerOperationTimeout       ParamItem `refreshable:"true"`
	WALBalancerNodeLostGracePeriod    ParamItem `refreshable:"true"`

	// balancer Policy
	WALBalancerPolicyName                               ParamItem `refreshable:"true"`
	WALBalancerPolicyAllowRebalance                     ParamItem `refreshable:"true"`
	WALBalancerPolicyMinRebalanceIntervalThreshold      ParamItem `refreshable:"true"`
	WALBalancerPolicyAllowRebalanceRecoveryLagThreshold ParamItem `refreshable:"true"`
	WALBalancerPolicyVChannelFairPChannelWeight         ParamItem `refreshable:"true"`
	WALBalancerPolicyVChannelFairVChannelWeight         ParamItem `refreshable:"true"`
	WALBalancerPolicyVChannelFairAntiAffinityWeight     ParamItem `refreshable:"true"`
	WALBalancerPolicyVChannelFairRebalanceTolerance     ParamItem `refreshable:"true"`
	WALBalancerPolicyVChannelFairRebalanceMaxStep       ParamItem `refreshable:"true"`
	WALBalancerExpectedInitialStreamingNodeNum          ParamItem `refreshable:"true"`

	// broadcaster
	WALBroadcasterConcurrencyRatio       ParamItem `refreshable:"false"`
	WALBroadcasterTombstoneCheckInternal ParamItem `refreshable:"true"`
	WALBroadcasterTombstoneMaxCount      ParamItem `refreshable:"true"`
	WALBroadcasterTombstoneMaxLifetime   ParamItem `refreshable:"true"`

	// idempotency
	IdempotencyMaxKeyLength ParamItem `refreshable:"true"`

	// txn
	TxnDefaultKeepaliveTimeout ParamItem `refreshable:"true"`
	TxnTombstoneMaxCount       ParamItem `refreshable:"true"`
	TxnTombstoneMaxLifetime    ParamItem `refreshable:"true"`

	// write ahead buffer
	WALWriteAheadBufferCapacity  ParamItem `refreshable:"true"`
	WALWriteAheadBufferKeepalive ParamItem `refreshable:"true"`

	// read ahead buffer size
	WALReadAheadBufferLength ParamItem `refreshable:"true"`

	// logging
	LoggingAppendSlowThreshold ParamItem `refreshable:"true"`

	// partial update
	PartialUpdateEnableCAS             ParamItem `refreshable:"false"`
	PartialUpdateVersionIndexMaxBytes  ParamItem `refreshable:"false"`
	PartialUpdateRecoveryDecodeTimeout ParamItem `refreshable:"true"`

	// primary key index
	PKIndexEnabled                  ParamItem `refreshable:"false"`
	PKIndexBlockCacheSize           ParamItem `refreshable:"false"`
	PKIndexMaxOpenFiles             ParamItem `refreshable:"false"`
	PKIndexMemTableSize             ParamItem `refreshable:"false"`
	PKIndexHandoverActiveBytes      ParamItem `refreshable:"true"`
	PKIndexHandoverMaxActiveL0Files ParamItem `refreshable:"true"`
	PKIndexHandoverTailBytes        ParamItem `refreshable:"true"`
	PKIndexHandoverMaxBackoff       ParamItem `refreshable:"true"`
	PKIndexManifestRefreshInterval  ParamItem `refreshable:"false"`

	// memory usage control
	FlushMemoryThreshold                 ParamItem `refreshable:"true"`
	FlushGrowingSegmentBytesHwmThreshold ParamItem `refreshable:"true"`
	FlushGrowingSegmentBytesLwmThreshold ParamItem `refreshable:"true"`

	// Flush control
	FlushL0MaxLifetime ParamItem `refreshable:"true"`
	FlushL0MaxRowNum   ParamItem `refreshable:"true"`
	FlushL0MaxSize     ParamItem `refreshable:"true"`

	// summary store retention
	SummaryMaxRetentionBytes        ParamItem `refreshable:"false"`
	SummaryMaxRetentionDuration     ParamItem `refreshable:"false"`
	SummaryGCIntervalDuration       ParamItem `refreshable:"false"`
	SummaryOrphanGCIntervalDuration ParamItem `refreshable:"false"`
	SummaryCacheBytesPerPChannel    ParamItem `refreshable:"false"`

	// recovery configuration.
	WALReplicaReadAheadBufferMemoryCapacity  ParamItem `refreshable:"false"`
	WALReplicaReadAheadBufferDiskCapacity    ParamItem `refreshable:"false"`
	WALReplicaReadAheadBufferDiskSegmentSize ParamItem `refreshable:"false"`

	WALRecoveryPersistInterval           ParamItem `refreshable:"true"`
	WALRecoveryMaxDirtyMessage           ParamItem `refreshable:"true"`
	WALRecoveryGracefulCloseTimeout      ParamItem `refreshable:"true"`
	WALRecoverySchemaExpirationTolerance ParamItem `refreshable:"true"`
	WALRecoveryTailLowWatermark          ParamItem `refreshable:"true"`
	WALRecoveryTailSoftWatermark         ParamItem `refreshable:"true"`
	WALRecoveryTailHighWatermark         ParamItem `refreshable:"true"`
	WALRecoveryFlushSizeThreshold        ParamItem `refreshable:"false"`
	WALRecoveryFlushMessageThreshold     ParamItem `refreshable:"false"`
	WALRecoveryFlushIdleMinSize          ParamItem `refreshable:"false"`
	WALRecoveryFlushIdleTimeout          ParamItem `refreshable:"false"`

	// idempotent write configuration.
	IdempotencyTTLPerPChannel                ParamItem `refreshable:"false"`
	IdempotencyMaxSizePerPChannel            ParamItem `refreshable:"false"`
	IdempotencyBestEffortMinCountPerVChannel ParamItem `refreshable:"false"`

	TransformLogCatchupConcurrencyPerPChannel ParamItem `refreshable:"true"`

	// wal rate limit
	WALRateLimitDefaultBurst                     ParamItem `refreshable:"true"`
	WALRateLimitNodeMemorySlowdownThreshold      ParamItem `refreshable:"true"`
	WALRateLimitNodeMemoryRejectThreshold        ParamItem `refreshable:"true"`
	WALRateLimitNodeMemoryRecoverThreshold       ParamItem `refreshable:"true"`
	WALRateLimitNodeMemoryAdaptiveRateLimit      AdaptiveRateLimitConfig
	WALRateLimitRecoveryStorageAdaptiveRateLimit AdaptiveRateLimitConfig
	WALRateLimitWABSlowdownRatio                 ParamItem `refreshable:"true"`
	WALRateLimitWABSlowdownRate                  ParamItem `refreshable:"true"`
	WALRateLimitWABRejectRatio                   ParamItem `refreshable:"true"`
	WALRateLimitAppendRateEnabled                ParamItem `refreshable:"true"`
	WALRateLimitAppendRateSlowdownThreshold      ParamItem `refreshable:"true"`
	WALRateLimitAppendRateRecoverThreshold       ParamItem `refreshable:"true"`
	WALRateLimitAppendRateAdaptiveRateLimit      AdaptiveRateLimitConfig

	// Old version message lastConfirmedMessageID window size
	OldVersionLastConfirmedWindowSize ParamItem `refreshable:"true"`

	// Empty TimeTick Filtering configuration
	DelegatorEmptyTimeTickMaxFilterInterval ParamItem `refreshable:"true"`
	FlushEmptyTimeTickMaxFilterInterval     ParamItem `refreshable:"true"`

	// Replication configuration
	ReplicationUseLocalReplicaConfig ParamItem `refreshable:"true"`

	// Replication filtering configuration
	ReplicationSkipMessageTypes ParamItem `refreshable:"false"`

	// Replication pending message queue configuration
	ReplicationPendingMessagesQueueLength  ParamItem `refreshable:"true"`
	ReplicationPendingMessagesQueueMaxSize ParamItem `refreshable:"true"`

	// Cluster Index StreamingNode unpinned HeadIndex cache budget
	ClusterHeadCacheCapacity ParamItem `refreshable:"true"`
	ClusterHeadMaxMemoryMB   ParamItem `refreshable:"true"`
}

func (p *streamingConfig) init(base *BaseTable) {
	p.ClusterHeadCacheCapacity = ParamItem{
		Key:          "streaming.clusterHeadCacheCapacity",
		Version:      "3.1.0",
		DefaultValue: "256",
		Doc:          "Maximum number of unpinned HeadSnapshotBinding entries retained in StreamingNode LRU cache.",
		Export:       true,
	}
	p.ClusterHeadCacheCapacity.Init(base.mgr)

	p.ClusterHeadMaxMemoryMB = ParamItem{
		Key:          "streaming.clusterHeadMaxMemoryMB",
		Version:      "3.1.0",
		DefaultValue: "512",
		Doc:          "Soft memory budget in MiB for unpinned HeadSnapshotBinding entries in StreamingNode LRU cache.",
		Export:       true,
	}
	p.ClusterHeadMaxMemoryMB.Init(base.mgr)
	p.SchemaCacheTTL = ParamItem{Key: "streaming.schemaCacheTTL", Version: "3.0.5", DefaultValue: "900", Doc: "Idle lifetime in seconds of cached schema bodies. Non-positive values disable schema body retention.", Export: true}
	p.SchemaCacheTTL.Init(base.mgr)

	// primary resource group
	p.PrimaryResourceGroup = ParamItem{
		Key:     "streaming.primaryResourceGroup",
		Version: "2.6.10",
		Doc: `The resource group name that WAL should be loaded on.
When this is set, only streaming nodes with the matching resource group label will be used for WAL operations.
The resource group label is set via environment variable MILVUS_SERVER_LABEL_RESOURCE_GROUP.
If empty, streaming nodes from all resource groups can be used.`,
		DefaultValue: "",
		Export:       false,
	}
	p.PrimaryResourceGroup.Init(base.mgr)

	// strict resource group isolation mode for streaming query node assignment
	p.StrictResourceGroupIsolationEnabled = ParamItem{
		Key:     "streaming.strictResourceGroupIsolation.enabled",
		Version: "2.6.10",
		Doc: `Enable strict resource group isolation mode for streaming query node assignment.
When enabled, streaming query nodes will only be assigned to replicas within their own resource group.
If streaming node resource groups do not cover all replica resource groups, replicas without matching
streaming nodes will not receive any streaming query node assignment.
When disabled (default), if resource group isolation cannot be satisfied, all streaming nodes will be
pooled together and assigned fairly across all replicas regardless of resource group boundaries.`,
		DefaultValue: "false",
		Export:       false,
	}
	p.StrictResourceGroupIsolationEnabled.Init(base.mgr)

	// scanner
	p.WALScannerPauseConsumption = ParamItem{
		Key:     "streaming.walScanner.pauseConsumption",
		Version: "2.6.8",
		Doc: `Whether to pause the scanner from consuming WAL messages, false by default.

This parameter can be used as a temporary mitigation when a StreamingNode
enters a crash loop and fails to execute UpdateReplicateConfigure (Primary-Secondary switchover) 
due to bugs. Pausing scanner consumption prevents the crash from being 
repeatedly triggered during the node's startup and recovery phase.

In such recovery scenarios, set this value to "true". After UpdateReplicateConfigure
completes successfully or the StreamingNode returns to a healthy state, 
this value should be set back to "false" to resume normal message processing.

This configuration is applied dynamically and does not require restarting the cluster.`,
		DefaultValue: "false",
		Export:       false,
	}
	p.WALScannerPauseConsumption.Init(base.mgr)

	// balancer
	p.WALBalancerTriggerInterval = ParamItem{
		Key:     "streaming.walBalancer.triggerInterval",
		Version: "2.6.0",
		Doc: `The interval of balance task trigger at background, 1 min by default.
It's ok to set it into duration string, such as 30s or 1m30s, see time.ParseDuration`,
		DefaultValue: "1m",
		Export:       true,
	}
	p.WALBalancerTriggerInterval.Init(base.mgr)
	p.WALBalancerBackoffInitialInterval = ParamItem{
		Key:     "streaming.walBalancer.backoffInitialInterval",
		Version: "2.6.0",
		Doc: `The initial interval of balance task trigger backoff, 10 ms by default.
It's ok to set it into duration string, such as 30s or 1m30s, see time.ParseDuration`,
		DefaultValue: "10ms",
		Export:       true,
	}
	p.WALBalancerBackoffInitialInterval.Init(base.mgr)
	p.WALBalancerBackoffMultiplier = ParamItem{
		Key:          "streaming.walBalancer.backoffMultiplier",
		Version:      "2.6.0",
		Doc:          "The multiplier of balance task trigger backoff, 2 by default",
		DefaultValue: "2",
		Export:       true,
	}
	p.WALBalancerBackoffMultiplier.Init(base.mgr)
	p.WALBalancerBackoffMaxInterval = ParamItem{
		Key:     "streaming.walBalancer.backoffMaxInterval",
		Version: "2.6.0",
		Doc: `The max interval of balance task trigger backoff, 5s by default.
It's ok to set it into duration string, such as 30s or 1m30s, see time.ParseDuration`,
		DefaultValue: "5s",
		Export:       true,
	}
	p.WALBalancerBackoffMaxInterval.Init(base.mgr)
	p.WALBalancerOperationTimeout = ParamItem{
		Key:     "streaming.walBalancer.operationTimeout",
		Version: "2.6.0",
		Doc: `The timeout of wal balancer operation, 30m by default.
If the operation exceeds this timeout, it will be canceled.`,
		DefaultValue: "30m",
		Export:       true,
	}
	p.WALBalancerOperationTimeout.Init(base.mgr)

	p.WALBalancerNodeLostGracePeriod = ParamItem{
		Key:          "streaming.walBalancer.nodeLostGracePeriod",
		Version:      "3.0.2",
		Doc:          "Minimum wait after losing the previous writer's session without a confirmed seal. Recovery overlaps this wait. Promotion skips it only for Pulsar exclusive or exclusiveWithFencing. Shared Pulsar, other backends and unknown targets retain the wait. Set to 0 to disable.",
		DefaultValue: "5s",
		Export:       true,
	}
	p.WALBalancerNodeLostGracePeriod.Init(base.mgr)

	p.WALBalancerPolicyName = ParamItem{
		Key:          "streaming.walBalancer.balancePolicy.name",
		Version:      "2.6.0",
		Doc:          "The multiplier of balance task trigger backoff, 2 by default",
		DefaultValue: "vchannelFair",
		Export:       true,
	}
	p.WALBalancerPolicyName.Init(base.mgr)

	p.WALBalancerPolicyAllowRebalance = ParamItem{
		Key:     "streaming.walBalancer.balancePolicy.allowRebalance",
		Version: "2.6.0",
		Doc: `Whether to allow rebalance, true by default.
If the rebalance is not allowed, only the lost wal recovery will be executed, the rebalance (move a pchannel from one node to another node) will be skipped.`,
		DefaultValue: "true",
		Export:       true,
	}
	p.WALBalancerPolicyAllowRebalance.Init(base.mgr)

	p.WALBalancerPolicyMinRebalanceIntervalThreshold = ParamItem{
		Key:          "streaming.walBalancer.balancePolicy.minRebalanceIntervalThreshold",
		Version:      "2.6.0",
		Doc:          `The max interval of rebalance for each wal, 5m by default.`,
		DefaultValue: "5m",
		Export:       true,
	}
	p.WALBalancerPolicyMinRebalanceIntervalThreshold.Init(base.mgr)

	p.WALBalancerPolicyAllowRebalanceRecoveryLagThreshold = ParamItem{
		Key:     "streaming.walBalancer.balancePolicy.allowRebalanceRecoveryLagThreshold",
		Version: "2.6.0",
		Doc: `The threshold of recovery lag for rebalance, 1s by default.
If the recovery lag is greater than this threshold, the rebalance of current pchannel is not allowed.`,
		DefaultValue: "1s",
		Export:       true,
	}
	p.WALBalancerPolicyAllowRebalanceRecoveryLagThreshold.Init(base.mgr)

	p.WALBalancerPolicyVChannelFairPChannelWeight = ParamItem{
		Key:     "streaming.walBalancer.balancePolicy.vchannelFair.pchannelWeight",
		Version: "2.6.0",
		Doc: `The weight of pchannel count in vchannelFair balance policy,
the pchannel count will more evenly distributed if the weight is greater, 0.4 by default`,
		DefaultValue: "0.4",
		Export:       true,
	}
	p.WALBalancerPolicyVChannelFairPChannelWeight.Init(base.mgr)

	p.WALBalancerPolicyVChannelFairVChannelWeight = ParamItem{
		Key:     "streaming.walBalancer.balancePolicy.vchannelFair.vchannelWeight",
		Version: "2.6.0",
		Doc: `The weight of vchannel count in vchannelFair balance policy,
the vchannel count will more evenly distributed if the weight is greater, 0.3 by default`,
		DefaultValue: "0.3",
		Export:       true,
	}
	p.WALBalancerPolicyVChannelFairVChannelWeight.Init(base.mgr)

	p.WALBalancerPolicyVChannelFairAntiAffinityWeight = ParamItem{
		Key:     "streaming.walBalancer.balancePolicy.vchannelFair.antiAffinityWeight",
		Version: "2.6.0",
		Doc: `The weight of affinity in vchannelFair balance policy,
the fewer VChannels belonging to the same Collection between two PChannels, the higher the affinity,
the vchannel of one collection will more evenly distributed if the weight is greater, 0.01 by default`,
		DefaultValue: "0.01",
		Export:       true,
	}
	p.WALBalancerPolicyVChannelFairAntiAffinityWeight.Init(base.mgr)

	p.WALBalancerPolicyVChannelFairRebalanceTolerance = ParamItem{
		Key:     "streaming.walBalancer.balancePolicy.vchannelFair.rebalanceTolerance",
		Version: "2.6.0",
		Doc: `The tolerance of vchannelFair balance policy, if the score of two balance result is less than the tolerance,
the balance result will be ignored, the lower tolerance, the sensitive rebalance, 0.01 by default`,
		DefaultValue: "0.01",
		Export:       true,
	}
	p.WALBalancerPolicyVChannelFairRebalanceTolerance.Init(base.mgr)

	p.WALBalancerPolicyVChannelFairRebalanceMaxStep = ParamItem{
		Key:     "streaming.walBalancer.balancePolicy.vchannelFair.rebalanceMaxStep",
		Version: "2.6.0",
		Doc: `Indicates how many pchannels will be considered as a batch for rebalancing,
the larger step, more aggressive and accurate rebalance,
it also determine the depth of depth first search method that is used to find the best balance result, 3 by default`,
		DefaultValue: "3",
		Export:       true,
	}
	p.WALBalancerPolicyVChannelFairRebalanceMaxStep.Init(base.mgr)

	p.WALBalancerExpectedInitialStreamingNodeNum = ParamItem{
		Key:     "streaming.walBalancer.expectedInitialStreamingNodeNum",
		Version: "2.6.9",
		Doc: `The expected initial streaming node number, 0 by default, means no expected initial streaming node number.
When the milvus is upgrading from 2.5 -> 2.6.9, the mixcoord will check if the expected initial streaming node number is reached,
then open the streaming service to continue the upgrade process.`,
		DefaultValue: "0",
		Export:       false,
	}
	p.WALBalancerExpectedInitialStreamingNodeNum.Init(base.mgr)

	p.WALBroadcasterConcurrencyRatio = ParamItem{
		Key:          "streaming.walBroadcaster.concurrencyRatio",
		Version:      "2.5.4",
		Doc:          `The concurrency ratio based on number of CPU for wal broadcaster, 4 by default.`,
		DefaultValue: "4",
		Export:       true,
	}
	p.WALBroadcasterConcurrencyRatio.Init(base.mgr)

	p.WALBroadcasterTombstoneCheckInternal = ParamItem{
		Key:     "streaming.walBroadcaster.tombstone.checkInternal",
		Version: "2.6.0",
		Doc: `The interval of garbage collection of tombstone, 5m by default.
Tombstone is used to reject duplicate submissions of DDL messages,
too few tombstones may lead to ABA issues in the state of milvus cluster.`,
		DefaultValue: "5m",
		Export:       false,
	}
	p.WALBroadcasterTombstoneCheckInternal.Init(base.mgr)

	p.WALBroadcasterTombstoneMaxCount = ParamItem{
		Key:     "streaming.walBroadcaster.tombstone.maxCount",
		Version: "2.6.0",
		Doc: `The maximum number of tombstones satisfying the persisted WAL checkpoint checks, 8192 by default.
After collecting expired eligible tombstones, evict the smallest BroadcastIDs until the
remaining eligible count is at most maxCount, even before their TTL expires.
Tombstones blocked by WAL checkpoints do not count toward this limit and cannot be evicted.`,
		DefaultValue: "8192",
		Export:       false,
	}
	p.WALBroadcasterTombstoneMaxCount.Init(base.mgr)

	p.WALBroadcasterTombstoneMaxLifetime = ParamItem{
		Key:     "streaming.walBroadcaster.tombstone.maxLifetime",
		Version: "2.6.0",
		Doc: `The tombstone age threshold for GC, 24h by default.
GC always requires every participating persisted WAL checkpoint to pass the broadcast.
Eligible tombstones may be evicted earlier to satisfy maxCount.
Coordinator recovery restarts the retention clock; checkpoint lag can extend it further.`,
		DefaultValue: "24h",
		Export:       false,
	}
	p.WALBroadcasterTombstoneMaxLifetime.Init(base.mgr)

	p.IdempotencyMaxKeyLength = ParamItem{
		Key:     "streaming.idempotency.maxKeyLength",
		Version: "2.6.6",
		Doc: `The max length in bytes of a client-supplied idempotency key, 256 by default.
The key is stored in the message properties of every write it guards, so an
oversized key inflates both the WAL entry and the in-memory dedup index.
Zero disables this key-length bound; requests that carry no key are accepted at any value.`,
		DefaultValue: "256",
		Export:       false,
	}
	p.IdempotencyMaxKeyLength.Init(base.mgr)

	// txn
	p.TxnDefaultKeepaliveTimeout = ParamItem{
		Key:          "streaming.txn.defaultKeepaliveTimeout",
		Version:      "2.5.0",
		Doc:          "The default keepalive timeout for wal txn, 10s by default",
		DefaultValue: "10s",
		Export:       true,
	}
	p.TxnDefaultKeepaliveTimeout.Init(base.mgr)
	p.TxnTombstoneMaxCount = ParamItem{
		Key:          "streaming.txn.tombstoneMaxCount",
		Version:      "3.0.0",
		DefaultValue: "1024",
		Doc:          "Maximum retained entries per WAL in each of the successful and expired transaction caches; zero disables retention.",
		Export:       true,
	}
	p.TxnTombstoneMaxCount.Init(base.mgr)
	p.TxnTombstoneMaxLifetime = ParamItem{
		Key:          "streaming.txn.tombstoneMaxLifetime",
		Version:      "3.0.0",
		DefaultValue: "1m",
		Doc:          "Maximum transaction result retention relative to WAL TimeTick; capacity eviction may shorten this window.",
		Export:       true,
	}
	p.TxnTombstoneMaxLifetime.Init(base.mgr)

	p.WALWriteAheadBufferCapacity = ParamItem{
		Key:          "streaming.walWriteAheadBuffer.capacity",
		Version:      "2.6.0",
		Doc:          "WAB cache capacity. Capacity/keepalive eviction only removes records consumed by RecoveryStorage and preserves the durable catchup anchor. Also scales walRateLimit.writeAheadBuffer.slowdownRatio.",
		DefaultValue: "64m",
		Export:       true,
	}
	p.WALWriteAheadBufferCapacity.Init(base.mgr)
	p.WALWriteAheadBufferKeepalive = ParamItem{
		Key:          "streaming.walWriteAheadBuffer.keepalive",
		Version:      "2.6.0",
		Doc:          "WAB cache TTL. Expired records are evictable only after RecoveryStorage consumes them; the durable catchup anchor is retained.",
		DefaultValue: "30s",
		Export:       true,
	}
	p.WALWriteAheadBufferKeepalive.Init(base.mgr)

	p.WALReadAheadBufferLength = ParamItem{
		Key:     "streaming.walReadAheadBuffer.length",
		Version: "2.6.0",
		Doc: `The buffer length (pending message count) of read ahead buffer of each wal scanner can be used, 128 by default.
Higher one will increase the throughput of wal message handling, but introduce higher memory utilization.
Use the underlying wal default value if 0 is given.`,
		DefaultValue: "128",
		Export:       true,
	}
	p.WALReadAheadBufferLength.Init(base.mgr)

	p.LoggingAppendSlowThreshold = ParamItem{
		Key:     "streaming.logging.appendSlowThreshold",
		Version: "2.6.0",
		Doc: `The threshold of slow log, 1s by default. 
If the wal implementation is woodpecker, the minimum threshold is 3s`,
		DefaultValue: "1s",
		Export:       true,
	}
	p.LoggingAppendSlowThreshold.Init(base.mgr)

	p.PartialUpdateEnableCAS = ParamItem{
		Key:          "streaming.partialUpdate.enableCAS",
		Version:      "3.0.4",
		DefaultValue: "true",
		Export:       false,
		Doc:          "Enable partial-update CAS conflict detection. Disabling it allows concurrent updates based on stale rows to overwrite each other. Requires StreamingNode restart.",
	}
	p.PartialUpdateEnableCAS.Init(base.mgr)

	p.PartialUpdateVersionIndexMaxBytes = ParamItem{
		Key:          "streaming.partialUpdate.versionIndexMaxBytes",
		Version:      "3.0.0",
		Doc:          "The node-wide memory budget for the partial update primary-key version index, 640000000 bytes by default",
		DefaultValue: "640000000",
		Export:       false,
	}
	p.PartialUpdateVersionIndexMaxBytes.Init(base.mgr)

	p.PartialUpdateRecoveryDecodeTimeout = ParamItem{
		Key:          "streaming.partialUpdate.recoveryDecodeTimeout",
		Version:      "3.0.4",
		DefaultValue: "5s",
		Export:       false,
		Doc:          "Total time budget, per WAL open, for rebuilding the write sets of pending transactions. A transaction whose bodies are not decoded within the budget is marked incomplete, and its commit is rejected and replayed. The budget is checked before each body decode, so 0 or a negative value marks every pending transaction with an insert or delete body incomplete. Larger values can delay WAL open when decoding stalls. Applies to WALs opened afterwards.",
	}
	p.PartialUpdateRecoveryDecodeTimeout.Init(base.mgr)

	p.PKIndexEnabled = ParamItem{
		Key:       "streaming.pkindex.enabled",
		Version:   "3.0.0",
		Forbidden: true,
		Doc: `Experimental. Whether creating new primary key indexes (index_type="KV", unique=true) is allowed.
Existing primary key indexes keep recovering and deduplicating on streaming nodes regardless of this switch. Off by default.`,
		DefaultValue: "false",
		Export:       false,
	}
	p.PKIndexEnabled.Init(base.mgr)

	p.PKIndexBlockCacheSize = ParamItem{
		Key:          "streaming.pkindex.blockCacheSize",
		Version:      "3.0.0",
		Forbidden:    true,
		Doc:          "The size of the committed SST block cache that all primary key indexes on one streaming node share. 0 (or non-positive) auto-sizes to 8% of the streaming node's cgroup memory (floor 64 MiB). Active/frozen generation Pebble DBs use a separate lazy cache sized to max(blockCacheSize, 512 MiB).",
		DefaultValue: "0",
		Formatter: func(v string) string {
			if parseSize(v) > 0 {
				return v
			}
			return strconv.FormatInt(defaultPKIndexBlockCacheBytes(), 10)
		},
		Export: true,
	}
	p.PKIndexBlockCacheSize.Init(base.mgr)

	p.PKIndexMaxOpenFiles = ParamItem{
		Key:          "streaming.pkindex.maxOpenFiles",
		Version:      "3.0.0",
		Forbidden:    true,
		Doc:          "The maximum number of open files in the table cache that all primary key indexes on one streaming node share.",
		DefaultValue: "4096",
		Export:       true,
	}
	p.PKIndexMaxOpenFiles.Init(base.mgr)

	p.PKIndexMemTableSize = ParamItem{
		Key:          "streaming.pkindex.memTableSize",
		Version:      "3.0.0",
		Doc:          "The memtable size of the primary key index of one vchannel.",
		DefaultValue: "32m",
		Export:       true,
	}
	p.PKIndexMemTableSize.Init(base.mgr)

	p.PKIndexHandoverActiveBytes = ParamItem{
		Key:          "streaming.pkindex.handover.activeBytes",
		Version:      "3.0.0",
		Doc:          "A vchannel hands over its primary key index writes to object storage after this many bytes of writes.",
		DefaultValue: "64m",
		Export:       true,
	}
	p.PKIndexHandoverActiveBytes.Init(base.mgr)

	p.PKIndexHandoverMaxActiveL0Files = ParamItem{
		Key:          "streaming.pkindex.handover.maxActiveL0Files",
		Version:      "3.0.0",
		Doc:          "A vchannel hands over its primary key index writes when the active generation accumulates this many L0 SST files. Set to 0 to disable.",
		DefaultValue: "12",
		Export:       true,
	}
	p.PKIndexHandoverMaxActiveL0Files.Init(base.mgr)

	p.PKIndexHandoverTailBytes = ParamItem{
		Key:          "streaming.pkindex.handover.tailBytes",
		Version:      "3.0.0",
		Doc:          "When the unpublished WAL tail reaches this size, the vchannel with the oldest committed primary key index hands over. Keep it below streaming.walRecovery.tail.lowWatermark.",
		DefaultValue: "2g",
		Export:       true,
	}
	p.PKIndexHandoverTailBytes.Init(base.mgr)

	p.PKIndexHandoverMaxBackoff = ParamItem{
		Key:          "streaming.pkindex.handover.maxBackoff",
		Version:      "3.0.0",
		Doc:          "The maximum wait between two attempts of a failed primary key index handover.",
		DefaultValue: "60s",
		Export:       true,
	}
	p.PKIndexHandoverMaxBackoff.Init(base.mgr)

	p.PKIndexManifestRefreshInterval = ParamItem{
		Key:          "streaming.pkindex.manifestRefreshInterval",
		Version:      "3.0.0",
		Doc:          "Interval between periodic streaming node checks for compacted primary key index manifests. Set to 0 to disable.",
		DefaultValue: "60s",
		Export:       false,
	}
	p.PKIndexManifestRefreshInterval.Init(base.mgr)

	p.FlushMemoryThreshold = ParamItem{
		Key:     "streaming.flush.memoryThreshold",
		Version: "2.6.0",
		Doc: `The threshold of memory usage for one streaming node,
If the memory usage is higher than this threshold, the node will try to trigger flush action to decrease the total of growing segment until growingSegmentBytesLwmThreshold,
the value should be in the range of (0, 1), 0.6 by default.`,
		DefaultValue: "0.6",
		Export:       true,
	}
	p.FlushMemoryThreshold.Init(base.mgr)

	p.FlushGrowingSegmentBytesHwmThreshold = ParamItem{
		Key:     "streaming.flush.growingSegmentBytesHwmThreshold",
		Version: "2.6.0",
		Doc: `The high watermark of total growing segment bytes for one streaming node,
If the total bytes of growing segment is greater than this threshold,
a flush process will be triggered to decrease total bytes of growing segment until growingSegmentBytesLwmThreshold, 0.2 by default`,
		DefaultValue: "0.2",
		Export:       true,
	}
	p.FlushGrowingSegmentBytesHwmThreshold.Init(base.mgr)

	p.FlushGrowingSegmentBytesLwmThreshold = ParamItem{
		Key:     "streaming.flush.growingSegmentBytesLwmThreshold",
		Version: "2.6.0",
		Doc: `The lower watermark of total growing segment bytes for one streaming node,
growing segment flush process will try to flush some growing segment into sealed 
until the total bytes of growing segment is less than this threshold, 0.1 by default.`,
		DefaultValue: "0.1",
		Export:       true,
	}
	p.FlushGrowingSegmentBytesLwmThreshold.Init(base.mgr)

	p.FlushL0MaxLifetime = ParamItem{
		Key:     "streaming.flush.l0.maxLifetime",
		Version: "2.6.0",
		Doc: `The max lifetime of l0 segment, 10 minutes by default.
If the l0 segment is older than this time, it will be flushed.`,
		DefaultValue: "10m",
		Export:       true,
	}
	p.FlushL0MaxLifetime.Init(base.mgr)

	p.FlushL0MaxRowNum = ParamItem{
		Key:     "streaming.flush.l0.maxRowNum",
		Version: "2.6.0",
		Doc: `The max row num of l0 segment, 500000 by default.
If the row num of l0 segment is greater than this num, it will be flushed.`,
		DefaultValue: "500000",
		Export:       true,
	}
	p.FlushL0MaxRowNum.Init(base.mgr)

	p.FlushL0MaxSize = ParamItem{
		Key:     "streaming.flush.l0.maxSize",
		Version: "2.6.0",
		Doc: `The max size of l0 segment, 32m by default.
If the binary size of l0 segment is greater than this size, it will be flushed.`,
		DefaultValue: "32m",
		Export:       true,
	}
	p.FlushL0MaxSize.Init(base.mgr)

	p.SummaryMaxRetentionBytes = ParamItem{
		Key:          "streaming.summary.maxRetentionBytes",
		Version:      "3.1.0",
		DefaultValue: "4GB",
		Export:       true,
		Doc:          "Retained WALSummary object capacity per PChannel. Regular GC runs only above this size and never removes a whole chunk if the remaining size would fall below it. Nonnegative integer with optional binary K/KB, M/MB or G/GB suffix. Zero disables only the capacity floor; invalid values prevent WAL opening. Applied when the WAL opens.",
	}
	p.SummaryMaxRetentionBytes.Init(base.mgr)
	p.SummaryMaxRetentionDuration = ParamItem{
		Key:          "streaming.summary.maxRetentionDuration",
		Version:      "3.1.0",
		DefaultValue: "24h",
		Export:       true,
		Doc:          "Minimum age of Summary history for regular GC and of object modification time for orphan GC. DataView and idempotency recovery dependencies remain protected. Applied when the WAL opens.",
	}
	p.SummaryMaxRetentionDuration.Init(base.mgr)
	p.SummaryGCIntervalDuration = ParamItem{
		Key:          "streaming.summary.gcIntervalDuration",
		Version:      "3.1.0",
		DefaultValue: "10m",
		Export:       true,
		Doc:          "Regular WALSummary GC interval. Nonpositive values disable regular GC. Applied when the WAL opens.",
	}
	p.SummaryGCIntervalDuration.Init(base.mgr)
	p.SummaryOrphanGCIntervalDuration = ParamItem{
		Key:          "streaming.summary.orphanGCIntervalDuration",
		Version:      "3.1.0",
		DefaultValue: "24h",
		Export:       true,
		Doc:          "Orphan WALSummary chunk and obsolete manifest GC interval. Nonpositive values disable orphan GC. Applied when the WAL opens.",
	}
	p.SummaryOrphanGCIntervalDuration.Init(base.mgr)

	p.SummaryCacheBytesPerPChannel = ParamItem{
		Key:          "streaming.summary.cacheBytesPerPChannel",
		Version:      "3.1.0",
		DefaultValue: "64MB",
		Doc:          "Encoded WALSummary chunk cache budget per PChannel. Zero disables residency. Indexes, in-flight reads and decoded delivery batches are accounted separately. Applied when the WAL opens.",
		Export:       true,
	}
	p.SummaryCacheBytesPerPChannel.Init(base.mgr)

	p.WALReplicaReadAheadBufferMemoryCapacity = ParamItem{
		Key:     "streaming.walReplica.readAheadBuffer.memoryCapacity",
		Version: "3.1.0", DefaultValue: "64MB", Export: true,
		Doc: "Memory budget per read-only WAL replica for assembled messages.",
	}
	p.WALReplicaReadAheadBufferMemoryCapacity.Init(base.mgr)

	p.WALReplicaReadAheadBufferDiskCapacity = ParamItem{
		Key:     "streaming.walReplica.readAheadBuffer.diskCapacity",
		Version: "3.1.0", DefaultValue: "16GB", Export: true,
		Doc: "Local spill budget shared by all read-only WAL replicas on this node. Zero disables disk spill.",
	}
	p.WALReplicaReadAheadBufferDiskCapacity.Init(base.mgr)

	p.WALReplicaReadAheadBufferDiskSegmentSize = ParamItem{
		Key:     "streaming.walReplica.readAheadBuffer.diskSegmentSize",
		Version: "3.1.0", DefaultValue: "64MB", Export: true,
		Doc: "Target size of each local WAL replica spill file.",
	}
	p.WALReplicaReadAheadBufferDiskSegmentSize.Init(base.mgr)

	p.WALRecoveryPersistInterval = ParamItem{
		Key:     "streaming.walRecovery.persistInterval",
		Version: "2.6.0",
		Doc: `The interval of persist recovery info, 10s by default. 
Every the interval, the recovery info of wal will try to persist, and the checkpoint of wal can be advanced.
Currently it only affect the recovery of wal, but not affect the recovery of data flush into object storage`,
		DefaultValue: "10s",
		Export:       true,
	}
	p.WALRecoveryPersistInterval.Init(base.mgr)

	p.WALRecoveryMaxDirtyMessage = ParamItem{
		Key:     "streaming.walRecovery.maxDirtyMessage",
		Version: "2.6.0",
		Doc: `The max dirty message count of wal recovery, 100 by default.
If there are more than this count of dirty message in wal recovery info, it will be persisted immediately, 
but not wait for the persist interval.`,
		DefaultValue: "100",
		Export:       true,
	}
	p.WALRecoveryMaxDirtyMessage.Init(base.mgr)

	p.WALRecoveryGracefulCloseTimeout = ParamItem{
		Key:     "streaming.walRecovery.gracefulCloseTimeout",
		Version: "2.6.0",
		Doc: `Deprecated. RecoveryStorage no longer persists recovery metadata during close.
This no-op setting is retained so existing configurations remain loadable.`,
		DefaultValue: "3s",
		Export:       true,
	}
	p.WALRecoveryGracefulCloseTimeout.Init(base.mgr)

	p.WALRecoveryTailLowWatermark = ParamItem{
		Key:          "streaming.walRecovery.tail.lowWatermark",
		Version:      "2.7.0",
		Doc:          "RecoveryStorage releases WAL append pressure after the unpublished WAL tail falls to this logical size.",
		DefaultValue: "4g",
		Export:       true,
	}
	p.WALRecoveryTailLowWatermark.Init(base.mgr)

	p.WALRecoveryTailSoftWatermark = ParamItem{
		Key:          "streaming.walRecovery.tail.softWatermark",
		Version:      "2.7.0",
		Doc:          "RecoveryStorage slows WAL append after the unpublished WAL tail reaches this logical size. Independent of the walRecovery.flush persistence thresholds.",
		DefaultValue: "8g",
		Export:       true,
	}
	p.WALRecoveryTailSoftWatermark.Init(base.mgr)

	p.WALRecoveryTailHighWatermark = ParamItem{
		Key:          "streaming.walRecovery.tail.highWatermark",
		Version:      "2.7.0",
		Doc:          "RecoveryStorage rejects new DML append after the unpublished WAL tail reaches this logical size.",
		DefaultValue: "16g",
		Export:       true,
	}
	p.WALRecoveryTailHighWatermark.Init(base.mgr)
	p.WALRecoveryFlushSizeThreshold = ParamItem{
		Key:     "streaming.walRecovery.flush.sizeThreshold",
		Version: "3.1.0", DefaultValue: "6g", Export: true,
		Doc: "Unpublished logical WAL bytes per PChannel that trigger WALSummary sealing and VChannel buffer persistence, without changing append rate limits. Nonpositive values disable this trigger. Applied when the WAL opens.",
	}
	p.WALRecoveryFlushSizeThreshold.Init(base.mgr)
	p.WALRecoveryFlushMessageThreshold = ParamItem{
		Key:     "streaming.walRecovery.flush.messageThreshold",
		Version: "3.1.0", DefaultValue: "6144", Export: true,
		Doc: "Unpublished persisted WAL message count per PChannel that triggers WALSummary sealing and VChannel buffer persistence, without changing append rate limits. Includes completed but unpublished messages and counts an assembled transaction once. Nonpositive values disable this trigger. Applied when the WAL opens.",
	}
	p.WALRecoveryFlushMessageThreshold.Init(base.mgr)
	p.WALRecoveryFlushIdleMinSize = ParamItem{
		Key:     "streaming.walRecovery.flush.idleMinSize",
		Version: "3.1.0", DefaultValue: "512MB", Export: true,
		Doc: "Unpublished logical WAL bytes per PChannel must exceed this size and remain idle for idleTimeout to trigger WALSummary sealing and VChannel buffer persistence, without changing append rate limits. Nonpositive values disable this trigger. Applied when the WAL opens.",
	}
	p.WALRecoveryFlushIdleMinSize.Init(base.mgr)
	p.WALRecoveryFlushIdleTimeout = ParamItem{
		Key:     "streaming.walRecovery.flush.idleTimeout",
		Version: "3.1.0", DefaultValue: "10m", Export: true,
		Doc: "Idle time without a newly observed persisted non-TimeTick WAL message before triggering buffer persistence above idleMinSize. TimeTicks and volatile heartbeats do not reset it; checkpoint publication does not refresh it. Does not change append rate limits. Nonpositive values disable this trigger. Applied when the WAL opens.",
	}
	p.WALRecoveryFlushIdleTimeout.Init(base.mgr)

	p.WALRecoverySchemaExpirationTolerance = ParamItem{
		Key:     "streaming.walRecovery.schemaExpirationTolerance",
		Version: "2.6.8",
		Doc: `The tolerance of schema expiration for wal recovery, 24h by default.
If the schema is older than (the channel checkpoint - tolerance), it will be removed forever.`,
		DefaultValue: "24h",
		Export:       false,
	}
	p.WALRecoverySchemaExpirationTolerance.Init(base.mgr)

	p.IdempotencyTTLPerPChannel = ParamItem{
		Key:          "streaming.idempotency.ttlPerPChannel",
		Version:      "3.1.0",
		DefaultValue: "1h",
		Doc:          "Idle lifetime of committed Insert idempotency records per PChannel. Duplicate access refreshes the in-memory lifetime; recovery uses the original WAL commit time. Applied when the WAL opens.",
		Export:       true,
	}
	p.IdempotencyTTLPerPChannel.Init(base.mgr)
	p.IdempotencyMaxSizePerPChannel = ParamItem{
		Key:          "streaming.idempotency.maxSizePerPChannel",
		Version:      "3.1.0",
		DefaultValue: "256MB",
		Doc:          "PChannel-wide estimated byte budget for committed Insert idempotency records. Eviction follows last access order. Recovery preselects a newest chunk suffix using encoded Insert and Idempotency section lengths and ttl, including one whole boundary chunk. This is not a process RSS limit. Applied when the WAL opens.",
		Export:       true,
	}
	p.IdempotencyMaxSizePerPChannel.Init(base.mgr)
	p.IdempotencyBestEffortMinCountPerVChannel = ParamItem{
		Key:          "streaming.idempotency.bestEffortMinCountPerVChannel",
		Version:      "3.1.0",
		DefaultValue: "16",
		Doc:          "Best-effort minimum retained-record count per VChannel. Capacity eviction prefers channels above this count; ttl and the PChannel maxSize take precedence. Recovery does not reserve this count. Zero disables the preference. Applied when the WAL opens.",
		Export:       true,
	}
	p.IdempotencyBestEffortMinCountPerVChannel.Init(base.mgr)

	p.QueryViewLiveEventDispatchConcurrencyPerPChannel = ParamItem{
		Key:          "streaming.queryView.liveEventDispatchConcurrencyRatioPerPChannel",
		Version:      "3.1.0",
		DefaultValue: "0.25",
		Doc:          "QueryRuntime live-event worker count per PChannel is max(1, floor(CPU count * ratio)). Updates existing worker pools dynamically.",
		Export:       true,
		Formatter: func(v string) string {
			return strconv.Itoa(max(1, int(float64(hardware.GetCPUNum())*getAsFloat(v))))
		},
	}
	p.QueryViewLiveEventDispatchConcurrencyPerPChannel.Init(base.mgr)

	p.TransformLogCatchupConcurrencyPerPChannel = ParamItem{
		Key:          "streaming.transformLog.catchupConcurrencyRatioPerPChannel",
		Version:      "3.1.0",
		DefaultValue: "0.25",
		Doc:          "TransformLog catch-up worker count for each consumer's PChannel stream is max(1, floor(CPU count * ratio)). Updates existing worker pools dynamically.",
		Export:       true,
		Formatter: func(v string) string {
			return strconv.Itoa(max(1, int(float64(hardware.GetCPUNum())*getAsFloat(v))))
		},
	}
	p.TransformLogCatchupConcurrencyPerPChannel.Init(base.mgr)

	p.OldVersionLastConfirmedWindowSize = ParamItem{
		Key:     "streaming.walScanner.oldVersionLastConfirmedWindowSize",
		Version: "2.6.13",
		Doc: `The sliding window size for synthesizing lastConfirmedMessageID on old version (v0) WAL messages.
Old version messages lack lastConfirmedMessageID, so the scanner synthesizes one using the message ID
from N messages ago. This bounds the WAL replay distance when a tailing scanner falls back to catchup
mode. A larger value means more replay on fallback but better data safety; a smaller value means faster
recovery but slightly more risk of missing messages.`,
		DefaultValue: "30",
		Export:       false,
	}
	p.OldVersionLastConfirmedWindowSize.Init(base.mgr)

	p.DelegatorEmptyTimeTickMaxFilterInterval = ParamItem{
		Key:     "streaming.delegator.emptyTimeTick.maxFilterInterval",
		Version: "2.6.9",
		Doc: `The max filter interval for empty time tick of delegator, 2s by default.
If the interval since last timetick is less than this config, the empty time tick will be filtered.`,
		DefaultValue: "2s",
		Export:       false,
	}
	p.DelegatorEmptyTimeTickMaxFilterInterval.Init(base.mgr)

	p.FlushEmptyTimeTickMaxFilterInterval = ParamItem{
		Key:     "streaming.flush.emptyTimeTick.maxFilterInterval",
		Version: "2.6.9",
		Doc: `The max filter interval for empty time tick of flush, 1s by default.
If the interval since last timetick is less than this config, the empty time tick will be filtered.
Because current flusher need the empty time tick to trigger the cp update,
too huge threshold will block the GetFlushState operation,
so we set 1 second here as a threshold.`,
		DefaultValue: "1s",
		Export:       false,
	}
	p.FlushEmptyTimeTickMaxFilterInterval.Init(base.mgr)

	p.ReplicationUseLocalReplicaConfig = ParamItem{
		Key:          "streaming.replication.useLocalReplicaConfig",
		Version:      "2.6.0",
		DefaultValue: "true",
		Doc:          "when true, the secondary CDC cluster uses its own cluster-level replica/resource-group config instead of the primary's config for replicated AlterLoadConfig messages",
		Export:       false,
	}
	p.ReplicationUseLocalReplicaConfig.Init(base.mgr)

	p.ReplicationSkipMessageTypes = ParamItem{
		Key:          "streaming.replication.skipMessageTypes",
		Version:      "2.6.11",
		Doc:          `Comma-separated list of message type names to skip when replicating to a secondary cluster. Messages of these types will be ignored by the secondary's replicate stream server.`,
		DefaultValue: "AlterResourceGroup,DropResourceGroup",
		Export:       false,
	}
	p.ReplicationSkipMessageTypes.Init(base.mgr)

	p.ReplicationPendingMessagesQueueLength = ParamItem{
		Key:          "streaming.replication.pendingMessagesQueueLength",
		Version:      "3.0.0",
		DefaultValue: "128",
		Doc:          "The capacity of pending message queue for each replication stream client.",
		Export:       true,
	}
	p.ReplicationPendingMessagesQueueLength.Init(base.mgr)

	p.ReplicationPendingMessagesQueueMaxSize = ParamItem{
		Key:          "streaming.replication.pendingMessagesQueueMaxSize",
		Version:      "3.0.0",
		DefaultValue: "134217728",
		Doc:          "The maximum size (in bytes) of pending message queue for each replication stream client. Default is 128MB.",
		Export:       true,
	}
	p.ReplicationPendingMessagesQueueMaxSize.Init(base.mgr)

	p.WALRateLimitDefaultBurst = ParamItem{
		Key:          "streaming.walRateLimit.defaultBurst",
		Version:      "2.6.9",
		Doc:          "The default burst size for the WAL rate limiter, 20MB by default. The burst size determines the maximum number of bytes that can be consumed at once.",
		DefaultValue: "20m",
		Export:       false,
	}
	p.WALRateLimitDefaultBurst.Init(base.mgr)

	p.WALRateLimitNodeMemorySlowdownThreshold = ParamItem{
		Key:          "streaming.walRateLimit.nodeMemory.slowdownThreshold",
		Version:      "2.6.9",
		Doc:          "When the memory usage is greater than this threshold, the node memory rate limiter will enter slowdown mode, 0.85 by default.",
		DefaultValue: "0.85",
		Export:       false,
	}
	p.WALRateLimitNodeMemorySlowdownThreshold.Init(base.mgr)

	p.WALRateLimitNodeMemoryRejectThreshold = ParamItem{
		Key:          "streaming.walRateLimit.nodeMemory.rejectThreshold",
		Version:      "2.6.9",
		Doc:          "When the memory usage is greater than this threshold, the node memory rate limiter will enter reject mode, 0.90 by default.",
		DefaultValue: "0.90",
		Export:       false,
	}
	p.WALRateLimitNodeMemoryRejectThreshold.Init(base.mgr)

	p.WALRateLimitNodeMemoryRecoverThreshold = ParamItem{
		Key:          "streaming.walRateLimit.nodeMemory.recoverThreshold",
		Version:      "2.6.9",
		Doc:          "When the memory usage is less than this threshold, the node memory rate limiter will enter recovery mode, 0.80 by default.",
		DefaultValue: "0.80",
		Export:       false,
	}
	p.WALRateLimitNodeMemoryRecoverThreshold.Init(base.mgr)

	p.WALRateLimitNodeMemoryAdaptiveRateLimit.init(base, "streaming.walRateLimit.nodeMemory.adaptiveRateLimit", AdaptiveRateLimitConfigDefaultValue{
		SlowdownStartupDelayInterval: "0",
		SlowdownHWM:                  "4mb",
		SlowdownLWM:                  "256kb",
		SlowdownDecreaseInterval:     "10s",
		SlowdownDecreaseRatio:        "0.8",
		SlowdownRejectDelayInterval:  "0",
		RecoveryHWM:                  "16mb",
		RecoveryLWM:                  "1mb",
		RecoveryNormalDelayInterval:  "10s",
		RecoveryIncremental:          "256kb",
		RecoveryIncreaseInterval:     "1s",
		Export:                       false,
	})

	p.WALRateLimitRecoveryStorageAdaptiveRateLimit.init(base, "streaming.walRateLimit.recoveryStorage.adaptiveRateLimit", AdaptiveRateLimitConfigDefaultValue{
		SlowdownStartupDelayInterval: "30s",
		SlowdownHWM:                  "32mb",
		SlowdownLWM:                  "512kb",
		SlowdownDecreaseInterval:     "10s",
		SlowdownDecreaseRatio:        "0.8",
		SlowdownRejectDelayInterval:  "90s",
		RecoveryHWM:                  "32mb",
		RecoveryLWM:                  "1mb",
		RecoveryNormalDelayInterval:  "30s",
		RecoveryIncremental:          "1mb",
		RecoveryIncreaseInterval:     "1s",
		Export:                       false,
	})

	p.WALRateLimitWABSlowdownRatio = ParamItem{
		Key:     "streaming.walRateLimit.writeAheadBuffer.slowdownRatio",
		Version: "3.1.0", DefaultValue: "1.5", Export: false,
		Doc: "Start proportional slowdown above this multiple of the WAB instance's cache capacity. Takes effect immediately; values below 1 are clamped to 1, invalid/non-finite values use 1.",
		Formatter: func(v string) string {
			ratio, err := strconv.ParseFloat(v, 64)
			if err != nil || ratio < 1 || math.IsNaN(ratio) || math.IsInf(ratio, 0) {
				return "1"
			}
			return v
		},
	}
	p.WALRateLimitWABSlowdownRatio.Init(base.mgr)
	p.WALRateLimitWABSlowdownRate = ParamItem{
		Key:     "streaming.walRateLimit.writeAheadBuffer.slowdownRate",
		Version: "3.1.0", DefaultValue: "32m", Export: false,
		Doc: "Producer byte rate per second at the WAB slowdown threshold. Takes effect immediately; invalid/nonpositive values use the default.",
	}
	p.WALRateLimitWABSlowdownRate.Init(base.mgr)
	p.WALRateLimitWABRejectRatio = ParamItem{
		Key:     "streaming.walRateLimit.writeAheadBuffer.rejectRatio",
		Version: "3.1.0", DefaultValue: "2", Export: false,
		Doc: "Reject new DML when WAB bytes reach this multiple of the slowdown threshold (capacity * slowdownRatio). Takes effect immediately. Must be finite and greater than 1; invalid values use 2.",
		Formatter: func(v string) string {
			ratio, err := strconv.ParseFloat(v, 64)
			if err != nil || ratio <= 1 || math.IsNaN(ratio) || math.IsInf(ratio, 0) {
				return "2"
			}
			return v
		},
	}
	p.WALRateLimitWABRejectRatio.Init(base.mgr)

	p.WALRateLimitAppendRateEnabled = ParamItem{
		Key:          "streaming.walRateLimit.appendRate.enabled",
		Version:      "2.6.10",
		Doc:          "Whether to enable the append rate limiter, true by default. When enabled, the rate limiter will throttle writes based on append rate thresholds.",
		DefaultValue: "false",
		Export:       false,
	}
	p.WALRateLimitAppendRateEnabled.Init(base.mgr)

	p.WALRateLimitAppendRateSlowdownThreshold = ParamItem{
		Key:          "streaming.walRateLimit.appendRate.slowdownThreshold",
		Version:      "2.6.10",
		Doc:          "When the append rate (bytes/sec) is greater than this threshold, the append rate limiter will enter slowdown mode, 32MB/s by default. This protects each WAL from being overloaded.",
		DefaultValue: "32m",
		Export:       false,
	}
	p.WALRateLimitAppendRateSlowdownThreshold.Init(base.mgr)

	p.WALRateLimitAppendRateRecoverThreshold = ParamItem{
		Key:          "streaming.walRateLimit.appendRate.recoverThreshold",
		Version:      "2.6.10",
		Doc:          "When the append rate (bytes/sec) is less than this threshold, the append rate limiter will enter recovery mode, 28MB/s by default. The gap between slowdown and recover threshold prevents oscillation.",
		DefaultValue: "28m",
		Export:       false,
	}
	p.WALRateLimitAppendRateRecoverThreshold.Init(base.mgr)

	p.WALRateLimitAppendRateAdaptiveRateLimit.init(base, "streaming.walRateLimit.appendRate.adaptiveRateLimit", AdaptiveRateLimitConfigDefaultValue{
		SlowdownStartupDelayInterval: "0",
		SlowdownHWM:                  "32mb",
		SlowdownLWM:                  "2mb",
		SlowdownDecreaseInterval:     "10s",
		SlowdownDecreaseRatio:        "0.9",
		SlowdownRejectDelayInterval:  "0",
		RecoveryHWM:                  "32mb",
		RecoveryLWM:                  "4mb",
		RecoveryNormalDelayInterval:  "10s",
		RecoveryIncremental:          "512kb",
		RecoveryIncreaseInterval:     "1s",
		Export:                       false,
	})
}

type AdaptiveRateLimitConfigDefaultValue struct {
	SlowdownStartupDelayInterval string
	SlowdownHWM                  string
	SlowdownLWM                  string
	SlowdownDecreaseInterval     string
	SlowdownDecreaseRatio        string
	SlowdownRejectDelayInterval  string
	RecoveryHWM                  string
	RecoveryLWM                  string
	RecoveryNormalDelayInterval  string
	RecoveryIncremental          string
	RecoveryIncreaseInterval     string

	Export bool
}

type AdaptiveRateLimitConfig struct {
	SlowdownStartupDelayInterval ParamItem `refreshable:"true"`
	SlowdownHWM                  ParamItem `refreshable:"true"`
	SlowdownLWM                  ParamItem `refreshable:"true"`
	SlowdownDecreaseInterval     ParamItem `refreshable:"true"`
	SlowdownDecreaseRatio        ParamItem `refreshable:"true"`
	SlowdownRejectDelayInterval  ParamItem `refreshable:"true"`
	RecoveryHWM                  ParamItem `refreshable:"true"`
	RecoveryLWM                  ParamItem `refreshable:"true"`
	RecoveryIncremental          ParamItem `refreshable:"true"`
	RecoveryIncreaseInterval     ParamItem `refreshable:"true"`
	RecoveryNormalDelayInterval  ParamItem `refreshable:"true"`
}

func (p *AdaptiveRateLimitConfig) init(
	base *BaseTable,
	prefix string,
	defaults AdaptiveRateLimitConfigDefaultValue,
) {
	p.SlowdownStartupDelayInterval = ParamItem{
		Key:          prefix + ".slowdown.startupDelayInterval",
		Version:      "2.6.10",
		Doc:          "The startup delay interval for adaptive rate limit slowdown, when the first time the rate limit enters slowdown mode, it will wait for this interval to take effect, " + defaults.SlowdownStartupDelayInterval + " by default.",
		DefaultValue: defaults.SlowdownStartupDelayInterval,
		Export:       defaults.Export,
	}
	p.SlowdownStartupDelayInterval.Init(base.mgr)

	p.SlowdownHWM = ParamItem{
		Key:          prefix + ".slowdown.hwm",
		Version:      "2.6.10",
		Doc:          "The high watermark of adaptive rate limit slowdown, the rate limit will be set to this value when slowdown mode is triggered, " + defaults.SlowdownHWM + "/s by default.",
		DefaultValue: defaults.SlowdownHWM,
		Export:       defaults.Export,
	}
	p.SlowdownHWM.Init(base.mgr)

	p.SlowdownLWM = ParamItem{
		Key:          prefix + ".slowdown.lwm",
		Version:      "2.6.10",
		Doc:          "The low watermark of adaptive rate limit slowdown, the rate limit will decrease until this value if slowdown mode is kept, " + defaults.SlowdownLWM + "/s by default.",
		DefaultValue: defaults.SlowdownLWM,
		Export:       defaults.Export,
	}
	p.SlowdownLWM.Init(base.mgr)

	p.SlowdownDecreaseInterval = ParamItem{
		Key:          prefix + ".slowdown.decreaseInterval",
		Version:      "2.6.10",
		Doc:          "The interval of adaptive rate limit slowdown decrease, the rate limit will decrease every this interval, " + defaults.SlowdownDecreaseInterval + " by default.",
		DefaultValue: defaults.SlowdownDecreaseInterval,
		Export:       defaults.Export,
	}
	p.SlowdownDecreaseInterval.Init(base.mgr)

	p.SlowdownDecreaseRatio = ParamItem{
		Key:          prefix + ".slowdown.decreaseRatio",
		Version:      "2.6.10",
		Doc:          "The ratio of adaptive rate limit slowdown decrease, the rate limit will decrease by this ratio every decrease interval, " + defaults.SlowdownDecreaseRatio + " by default.",
		DefaultValue: defaults.SlowdownDecreaseRatio,
		Export:       defaults.Export,
	}
	p.SlowdownDecreaseRatio.Init(base.mgr)

	p.SlowdownRejectDelayInterval = ParamItem{
		Key:          prefix + ".slowdown.rejectDelayInterval",
		Version:      "2.6.10",
		Doc:          "The delay interval of adaptive rate limit slowdown to reject mode after slowdown reaches low watermark; 0 means no reject operation will be triggered, " + defaults.SlowdownRejectDelayInterval + " by default.",
		DefaultValue: defaults.SlowdownRejectDelayInterval,
		Export:       defaults.Export,
	}
	p.SlowdownRejectDelayInterval.Init(base.mgr)

	p.RecoveryHWM = ParamItem{
		Key:          prefix + ".recovery.hwm",
		Version:      "2.6.10",
		Doc:          "The high watermark of adaptive rate limit recovery, the rate limit will increase until this value if recovery mode is kept, " + defaults.RecoveryHWM + "/s by default.",
		DefaultValue: defaults.RecoveryHWM,
		Export:       defaults.Export,
	}
	p.RecoveryHWM.Init(base.mgr)

	p.RecoveryLWM = ParamItem{
		Key:          prefix + ".recovery.lwm",
		Version:      "2.6.10",
		Doc:          "The low watermark of adaptive rate limit recovery, the rate limit will be set to this value when recovery mode is triggered, " + defaults.RecoveryLWM + "/s by default.",
		DefaultValue: defaults.RecoveryLWM,
		Export:       defaults.Export,
	}
	p.RecoveryLWM.Init(base.mgr)

	p.RecoveryIncreaseInterval = ParamItem{
		Key:          prefix + ".recovery.increaseInterval",
		Version:      "2.6.10",
		Doc:          "The delay interval of adaptive rate limit recovery increase, the rate limit will increase every this interval, " + defaults.RecoveryIncreaseInterval + " by default.",
		DefaultValue: defaults.RecoveryIncreaseInterval,
		Export:       defaults.Export,
	}
	p.RecoveryIncreaseInterval.Init(base.mgr)

	p.RecoveryIncremental = ParamItem{
		Key:          prefix + ".recovery.incremental",
		Version:      "2.6.10",
		Doc:          "The incremental of adaptive rate limit recovery, the rate limit will increase by this value every increase interval, " + defaults.RecoveryIncremental + "/s by default.",
		DefaultValue: defaults.RecoveryIncremental,
		Export:       defaults.Export,
	}
	p.RecoveryIncremental.Init(base.mgr)

	p.RecoveryNormalDelayInterval = ParamItem{
		Key:          prefix + ".recovery.normalDelayInterval",
		Version:      "2.6.10",
		Doc:          "The delay interval of adaptive rate limit recovery to normal mode after recovery reaches high watermark, " + defaults.RecoveryNormalDelayInterval + " by default.",
		DefaultValue: defaults.RecoveryNormalDelayInterval,
		Export:       defaults.Export,
	}
	p.RecoveryNormalDelayInterval.Init(base.mgr)
}

// runtimeConfig is just a private environment value table.
type runtimeConfig struct {
	createTime   atomic.Time
	updateTime   atomic.Time
	role         atomic.String
	nodeID       atomic.Int64
	isStandalone atomic.Bool // cached flag derived from role, avoids repeated string comparison
	components   typeutil.ConcurrentSet[string]
}

type integrationTestConfig struct {
	IntegrationMode ParamItem `refreshable:"false"`
}

func (p *integrationTestConfig) init(base *BaseTable) {
	p.IntegrationMode = ParamItem{
		Key:          "integration.test.mode",
		Version:      "2.2.0",
		DefaultValue: "false",
		PanicIfEmpty: true,
	}
	p.IntegrationMode.Init(base.mgr)
}

func (params *ComponentParam) Save(key string, value string) error {
	return params.baseTable.Save(key, value)
}

func (params *ComponentParam) SaveGroup(group map[string]string) error {
	return params.baseTable.SaveGroup(group)
}

func (params *ComponentParam) Remove(key string) error {
	return params.baseTable.Remove(key)
}

func (params *ComponentParam) Reset(key string) error {
	return params.baseTable.Reset(key)
}

func (params *ComponentParam) GetWithDefault(key string, dft string) string {
	return params.baseTable.GetWithDefault(key, dft)
}

const (
	// defaultPKIndexBlockCachePercent is the fraction of cgroup-aware streaming
	// node memory allocated to the shared PKIndex block cache when
	// streaming.pkindex.blockCacheSize is 0 (auto-sized).
	defaultPKIndexBlockCachePercent = 8
	// minPKIndexBlockCacheBytes floors the auto-sized PKIndex block cache so
	// tiny containers or environments with unavailable memory reporting still
	// keep a usable cache.
	minPKIndexBlockCacheBytes uint64 = 64 << 20
)

func defaultPKIndexBlockCacheBytes() int64 {
	mem := hardware.GetMemoryCount()
	// Exact 8% without uint64 overflow.
	bytes := (mem/100)*defaultPKIndexBlockCachePercent + ((mem%100)*defaultPKIndexBlockCachePercent)/100
	if bytes < minPKIndexBlockCacheBytes {
		return int64(minPKIndexBlockCacheBytes)
	}
	if bytes > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(bytes)
}

// CredentialBrokerPolicy returns the immutable policy captured during initialization.
func (p *commonConfig) CredentialBrokerPolicy() *specutil.BrokerPolicy {
	return p.credentialBrokerPolicy
}
