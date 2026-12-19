package wp

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/fileutil"
	wpMetrics "github.com/zilliztech/woodpecker/common/metrics"
	wpStorageClient "github.com/zilliztech/woodpecker/common/objectstorage"
	"github.com/zilliztech/woodpecker/woodpecker"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/registry"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func init() {
	// register the builder to the wal registry.
	registry.RegisterBuilder(&builderImpl{})
	// register the unmarshaler to the message registry.
	message.RegisterMessageIDUnmsarshaler(message.WALNameWoodpecker, UnmarshalMessageID)
}

// builderImpl is the builder for woodpecker opener.
type builderImpl struct{}

// Name of the wal builder, should be a lowercase string.
func (b *builderImpl) Name() message.WALName {
	return message.WALNameWoodpecker
}

// Build build a wal instance.
//
// The registry caches the opener per walName, so this runs at most once per process and
// the storage mode picked here is never revisited.
func (b *builderImpl) Build() (walimpls.OpenerImpls, error) {
	mlog.Info(context.TODO(), "start building wp opener")
	cfg, err := b.getWpConfig()
	if err != nil {
		return nil, err
	}
	if cfg.Woodpecker.Storage.RootPath == "default" {
		base := paramtable.Get().LocalStorageCfg.Path.GetValue()
		cfg.Woodpecker.Storage.RootPath = fmt.Sprintf("%s/%s", base, common.WoodpeckerRootPath)
		if cfg.Woodpecker.Storage.IsStorageLocal() {
			// Milvus owns the default wp subdirectory. Sync it through the provisioned
			// localStorage.path before startup. Explicit roots are provisioned by the operator.
			if err := fileutil.MkdirAllSyncUnder(base, cfg.Woodpecker.Storage.RootPath, 0o755); err != nil {
				return nil, err
			}
		}
	}
	wpMetrics.RegisterClientMetricsWithRegisterer(metrics.GetRegisterer())
	var storageClient wpStorageClient.ObjectStorage
	if cfg.Woodpecker.Storage.IsStorageMinio() {
		storageClient, err = wpStorageClient.NewObjectStorage(context.Background(), cfg)
		if err != nil {
			return nil, err
		}
		mlog.Info(context.TODO(), "create minio handler finish while building wp opener")
	}
	etcdCli, err := getEtcdClient(context.TODO())
	if err != nil {
		return nil, err
	}
	mlog.Info(context.TODO(), "create etcd client finish while building wp opener")
	var wpClient woodpecker.Client
	mlog.Info(context.TODO(), "create woodpecker client",
		mlog.String("storageType", cfg.Woodpecker.Storage.Type))
	if cfg.Woodpecker.Storage.IsStorageService() {
		wpClient, err = woodpecker.NewClient(context.Background(), cfg, etcdCli, true)
	} else {
		wpMetrics.RegisterServerMetricsWithRegisterer(metrics.GetRegisterer())
		wpClient, err = woodpecker.NewEmbedClient(context.Background(), cfg, etcdCli, storageClient, true)
	}
	if err != nil {
		return nil, err
	}
	mlog.Info(context.TODO(), "build wp opener finish", mlog.String("wpClientInstance", fmt.Sprintf("%p", wpClient)))
	return &openerImpl{
		c: wpClient,
	}, nil
}

func (b *builderImpl) getWpConfig() (*config.Configuration, error) {
	// The etcd config source is only refreshed by a periodic poll, while a WAL switch
	// reaches this node through the WAL broadcast within milliseconds. Read etcd
	// linearizably first so a woodpecker configuration written just before the switch is
	// already visible here; the opener is built once, so a stale read would be permanent.
	if bt := paramtable.GetBaseTable(); bt != nil {
		start := time.Now()
		refreshed, err := bt.RefreshRemoteConfigsLinearizable()
		if err != nil {
			// Fail closed: the last polled snapshot may be exactly the stale one this refresh
			// is meant to replace. The opener is only cached on success, so the WAL open is
			// retried instead of settling on the wrong mode for the life of the process.
			return nil, merr.Wrap(err, "failed to refresh remote configs before building wp opener")
		}
		if refreshed {
			mlog.Info(context.TODO(), "refreshed remote configs linearizably before building wp opener",
				mlog.Duration("cost", time.Since(start)))
		}
	}
	wpConfig, err := config.NewConfiguration()
	if err != nil {
		return nil, err
	}
	err = setCustomWpConfig(wpConfig, &paramtable.Get().WoodpeckerCfg)
	if err != nil {
		return nil, err
	}
	return wpConfig, nil
}

func setCustomWpConfig(wpConfig *config.Configuration, cfg *paramtable.WoodpeckerConfig) error {
	return setCustomWpConfigWithCallbacks(wpConfig, cfg, true)
}

// setCustomWpProbeConfig applies the Milvus settings needed by a read-only
// health probe without changing the process-wide ParamItem callbacks.
func setCustomWpProbeConfig(wpConfig *config.Configuration, cfg *paramtable.WoodpeckerConfig) error {
	return setCustomWpConfigWithCallbacks(wpConfig, cfg, false)
}

func setCustomWpConfigWithCallbacks(wpConfig *config.Configuration, cfg *paramtable.WoodpeckerConfig, registerCallbacks bool) error {
	// set the rootPath as the prefix for wp object storage
	wpConfig.Woodpecker.Meta.Prefix = cfg.MetaPrefix.GetValue()
	wpConfig.Etcd.RootPath = paramtable.Get().EtcdCfg.RootPath.GetValue()
	// logClient
	wpConfig.Woodpecker.Client.Auditor.MaxInterval = config.NewDurationSecondsFromInt(int(cfg.AuditorMaxInterval.GetAsDurationByParse().Seconds()))
	// Both are rejected below 1s by Woodpecker's Validate(), which runs before these overrides
	// land. For a deadline, being dropped is the dangerous direction rather than the safe one:
	// at <= 0 the auditor skips context.WithTimeout entirely, and its own context carries no
	// deadline, so SegmentCompact runs against an unresponsive node with no bound at all. The
	// pass budget does not rescue it either -- that is checked between segments and lets an
	// in-flight one run to completion, so a hung attempt blocks the whole walk for that log,
	// stalling truncation, snapshot publication and the orphan sweep with it.
	if v := int(cfg.AuditorCompactionAttemptTimeout.GetAsDurationByParse().Seconds()); v > 0 {
		wpConfig.Woodpecker.Client.Auditor.CompactionAttemptTimeout = config.NewDurationSecondsFromInt(v)
	} else {
		mlog.Warn(context.TODO(), "invalid woodpecker auditor compactionAttemptTimeout, keeping woodpecker built-in default",
			mlog.String("value", cfg.AuditorCompactionAttemptTimeout.GetValue()))
	}
	if v := int(cfg.AuditorCompactionPassBudget.GetAsDurationByParse().Seconds()); v > 0 {
		wpConfig.Woodpecker.Client.Auditor.CompactionPassBudget = config.NewDurationSecondsFromInt(v)
	} else {
		mlog.Warn(context.TODO(), "invalid woodpecker auditor compactionPassBudget, keeping woodpecker built-in default",
			mlog.String("value", cfg.AuditorCompactionPassBudget.GetValue()))
	}
	wpConfig.Woodpecker.Client.SegmentAppend.MaxRetries = cfg.AppendMaxRetries.GetAsInt()
	wpConfig.Woodpecker.Client.SegmentAppend.QueueSize = cfg.AppendQueueSize.GetAsInt()
	// GetAsInt/GetAsSize return 0 on a parse failure (e.g. a typo like "1,000"),
	// indistinguishable from an explicit 0 by return value alone. maxBatchEntries<=0
	// would be clamped by woodpecker to 1 (silently disabling batching), so any
	// non-positive value keeps woodpecker's built-in default (already populated by
	// NewConfiguration: 1000 / 2000000) with a warn. maxBatchBytes==0 is legal
	// ("no byte limit"), so an explicit "0" is passed through and only a real
	// parse failure falls back.
	if v := cfg.AppendMaxBatchEntries.GetAsInt(); v > 0 {
		wpConfig.Woodpecker.Client.SegmentAppend.MaxBatchEntries = v
	} else {
		mlog.Warn(context.TODO(), "invalid woodpecker maxBatchEntries, keeping woodpecker built-in default",
			mlog.String("value", cfg.AppendMaxBatchEntries.GetValue()))
	}
	if v := cfg.AppendMaxBatchBytes.GetAsSize(); v > 0 {
		wpConfig.Woodpecker.Client.SegmentAppend.MaxBatchBytes = config.NewByteSize(v)
	} else if strings.TrimSpace(cfg.AppendMaxBatchBytes.GetValue()) == "0" {
		wpConfig.Woodpecker.Client.SegmentAppend.MaxBatchBytes = config.NewByteSize(0)
	} else {
		mlog.Warn(context.TODO(), "invalid woodpecker maxBatchBytes, keeping woodpecker built-in default",
			mlog.String("value", cfg.AppendMaxBatchBytes.GetValue()))
	}
	wpConfig.Woodpecker.Client.SegmentRollingPolicy.MaxSize = config.NewByteSize(cfg.SegmentRollingMaxSize.GetAsSize())
	wpConfig.Woodpecker.Client.SegmentRollingPolicy.MaxInterval = config.NewDurationSecondsFromInt(int(cfg.SegmentRollingMaxTime.GetAsDurationByParse().Seconds()))
	wpConfig.Woodpecker.Client.SegmentRollingPolicy.MaxBlocks = cfg.SegmentRollingMaxBlocks.GetAsInt64()
	wpConfig.Woodpecker.Client.DirectRead.Enabled = cfg.DirectReadEnabled.GetAsBool()
	// Woodpecker validates these defaults in NewConfiguration before Milvus applies
	// its overrides. GetAsSize/GetAsInt return 0 for malformed input, while a
	// non-positive direct-read batch size can make a sealed segment look like EOF
	// without scheduling any block reads, and a non-positive pool size is treated as
	// unbounded. Keep the already-validated Woodpecker values on invalid input.
	if v := cfg.DirectReadMaxBatchSize.GetAsSize(); v > 0 {
		wpConfig.Woodpecker.Client.DirectRead.MaxBatchSize = config.NewByteSize(v)
	} else {
		mlog.Warn(context.TODO(), "invalid woodpecker directRead maxBatchSize, keeping woodpecker built-in default",
			mlog.String("value", cfg.DirectReadMaxBatchSize.GetValue()))
	}
	if v := cfg.DirectReadMaxFetchThreads.GetAsInt(); v > 0 {
		wpConfig.Woodpecker.Client.DirectRead.MaxFetchThreads = v
	} else {
		mlog.Warn(context.TODO(), "invalid woodpecker directRead maxFetchThreads, keeping woodpecker built-in default",
			mlog.String("value", cfg.DirectReadMaxFetchThreads.GetValue()))
	}

	// client operational bounds
	setClientOperationalConfig(wpConfig, cfg)

	// quorum configuration
	setQuorumConfigWithCallbacks(wpConfig, cfg, registerCallbacks)

	// logStore
	wpConfig.Woodpecker.Logstore.SegmentSyncPolicy.MaxInterval = config.NewDurationMillisecondsFromInt(int(cfg.SyncMaxInterval.GetAsDurationByParse().Milliseconds()))
	wpConfig.Woodpecker.Logstore.SegmentSyncPolicy.MaxIntervalForLocalStorage = config.NewDurationMillisecondsFromInt(int(cfg.SyncMaxIntervalForLocalStorage.GetAsDurationByParse().Milliseconds()))
	// NOTE: SyncMaxIntervalForService is intentionally NOT wired here. It is only
	// consumed by woodpecker's staged-storage writer, which is instantiated solely
	// when storage.type == "service" — i.e. inside a standalone woodpecker log-store
	// server that milvus talks to as a pure client (NewClient). That server is
	// configured from its own config file, not from setCustomWpConfig; in embed mode
	// the in-process server uses the disk/object-storage writer and never touches
	// staged storage. The woodpecker.logstore.segmentSyncPolicy.maxIntervalForService
	// key in milvus.yaml therefore exists only as the config surface for that
	// server-side deployment path: open-source installs hand the same milvus.yaml to
	// the woodpecker server, so the key reaches it (and is validated) there, not here.
	wpConfig.Woodpecker.Logstore.SegmentSyncPolicy.MaxEntries = cfg.SyncMaxEntries.GetAsInt()
	wpConfig.Woodpecker.Logstore.SegmentSyncPolicy.MaxBytes = config.NewByteSize(cfg.SyncMaxBytes.GetAsSize())
	wpConfig.Woodpecker.Logstore.SegmentSyncPolicy.MaxFlushRetries = cfg.FlushMaxRetries.GetAsInt()
	wpConfig.Woodpecker.Logstore.SegmentSyncPolicy.MaxFlushSize = config.NewByteSize(cfg.FlushMaxSize.GetAsSize())
	wpConfig.Woodpecker.Logstore.SegmentSyncPolicy.MaxFlushThreads = cfg.FlushMaxThreads.GetAsInt()
	wpConfig.Woodpecker.Logstore.SegmentSyncPolicy.RetryInterval = config.NewDurationMillisecondsFromInt(int(cfg.RetryInterval.GetAsDurationByParse().Milliseconds()))
	wpConfig.Woodpecker.Logstore.SegmentCompactionPolicy.MaxBytes = config.NewByteSize(cfg.CompactionSize.GetAsSize())
	wpConfig.Woodpecker.Logstore.SegmentCompactionPolicy.MaxParallelUploads = cfg.CompactionMaxParallelUploads.GetAsInt()
	wpConfig.Woodpecker.Logstore.SegmentCompactionPolicy.MaxParallelReads = cfg.CompactionMaxParallelReads.GetAsInt()
	// Woodpecker's Validate() rejects a non-positive timeout, a non-positive inflight
	// ceiling and a watermark outside (0, 1], but it runs inside NewConfiguration above,
	// before these overrides land, so nothing re-checks them here. Each bad value fails
	// silently rather than loudly: a sub-second timeout truncates to 0 and makes every
	// compaction expire immediately, and either memory value out of range switches off
	// the bound it configures. Keep the already-validated Woodpecker value and warn.
	if v := int(cfg.CompactionTimeout.GetAsDurationByParse().Seconds()); v > 0 {
		wpConfig.Woodpecker.Logstore.SegmentCompactionPolicy.Timeout = config.NewDurationSecondsFromInt(v)
	} else {
		mlog.Warn(context.TODO(), "invalid woodpecker segmentCompactionPolicy timeout, keeping woodpecker built-in default",
			mlog.String("value", cfg.CompactionTimeout.GetValue()))
	}
	if v := cfg.CompactionMaxInflightMemory.GetAsSize(); v > 0 {
		wpConfig.Woodpecker.Logstore.SegmentCompactionPolicy.MaxInflightMemory = config.NewByteSize(v)
	} else {
		mlog.Warn(context.TODO(), "invalid woodpecker segmentCompactionPolicy maxInflightMemory, keeping woodpecker built-in default",
			mlog.String("value", cfg.CompactionMaxInflightMemory.GetValue()))
	}
	if v := cfg.CompactionMemoryHighWatermark.GetAsFloat(); v > 0 && v <= 1 {
		wpConfig.Woodpecker.Logstore.SegmentCompactionPolicy.MemoryHighWatermark = v
	} else {
		mlog.Warn(context.TODO(), "invalid woodpecker segmentCompactionPolicy memoryHighWatermark, keeping woodpecker built-in default",
			mlog.String("value", cfg.CompactionMemoryHighWatermark.GetValue()))
	}
	// maxWorkers is the one value in this range that is safe unguarded: NewSyncScheduler
	// falls back to its own default when handed a non-positive count.
	wpConfig.Woodpecker.Logstore.SyncScheduler.MaxWorkers = cfg.SyncSchedulerMaxWorkers.GetAsInt()
	wpConfig.Woodpecker.Logstore.SegmentReadPolicy.MaxBatchSize = config.NewByteSize(cfg.ReaderMaxBatchSize.GetAsSize())
	wpConfig.Woodpecker.Logstore.SegmentReadPolicy.MaxFetchThreads = cfg.ReaderMaxFetchThreads.GetAsInt()
	wpConfig.Woodpecker.Logstore.RetentionPolicy.TTL = int(cfg.RetentionTTL.GetAsDurationByParse().Milliseconds() / 1000) // convert to seconds
	wpConfig.Woodpecker.Logstore.FencePolicy.ConditionWrite = cfg.FencePolicyConditionWrite.GetValue()

	// storage
	wpConfig.Woodpecker.Storage.Type = cfg.StorageType.GetValue()
	wpConfig.Woodpecker.Storage.RootPath = cfg.RootPath.GetValue()

	// set bucketName
	wpConfig.Minio.BucketName = paramtable.Get().MinioCfg.BucketName.GetValue()
	wpConfig.Minio.RootPath = fmt.Sprintf("%s/%s", paramtable.Get().MinioCfg.RootPath.GetValue(), common.WoodpeckerRootPath)
	wpConfig.Minio.UseSSL = paramtable.Get().MinioCfg.UseSSL.GetAsBool()
	wpConfig.Minio.UseIAM = paramtable.Get().MinioCfg.UseIAM.GetAsBool()
	addr := paramtable.Get().MinioCfg.Address.GetValue()
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		wpConfig.Minio.Address = addr
	} else {
		wpConfig.Minio.Address = host
	}
	wpConfig.Minio.Port = paramtable.Get().MinioCfg.Port.GetAsInt()
	wpConfig.Minio.Region = paramtable.Get().MinioCfg.Region.GetValue()
	wpConfig.Minio.Ssl.TlsCACert = paramtable.Get().MinioCfg.SslCACert.GetValue()
	wpConfig.Minio.SecretAccessKey = paramtable.Get().MinioCfg.SecretAccessKey.GetValue()
	wpConfig.Minio.AccessKeyID = paramtable.Get().MinioCfg.AccessKeyID.GetValue()
	wpConfig.Minio.GcpCredentialJSON = paramtable.Get().MinioCfg.GcpCredentialJSON.GetValue()
	wpConfig.Minio.CloudProvider = paramtable.Get().MinioCfg.CloudProvider.GetValue()
	wpConfig.Minio.ListObjectsMaxKeys = paramtable.Get().MinioCfg.ListObjectsMaxKeys.GetAsInt()
	wpConfig.Minio.CreateBucket = true
	wpConfig.Minio.IamEndpoint = paramtable.Get().MinioCfg.IAMEndpoint.GetValue()
	wpConfig.Minio.UseVirtualHost = paramtable.Get().MinioCfg.UseVirtualHost.GetAsBool()
	wpConfig.Minio.RequestTimeoutMs = config.NewDurationMillisecondsFromInt(paramtable.Get().MinioCfg.RequestTimeoutMs.GetAsInt())
	wpConfig.Minio.LogLevel = paramtable.Get().LogCfg.Level.GetValue()

	// set log
	wpConfig.Log.Level = paramtable.Get().LogCfg.Level.GetValue()
	wpConfig.Log.Format = paramtable.Get().LogCfg.Format.GetValue()
	wpConfig.Log.Stdout = paramtable.Get().LogCfg.Stdout.GetAsBool()
	wpConfig.Log.File.RootPath = paramtable.Get().LogCfg.RootPath.GetValue()
	wpConfig.Log.File.MaxSize = paramtable.Get().LogCfg.MaxSize.GetAsInt()
	wpConfig.Log.File.MaxAge = paramtable.Get().LogCfg.MaxAge.GetAsInt()
	wpConfig.Log.File.MaxBackups = paramtable.Get().LogCfg.MaxBackups.GetAsInt()

	return nil
}

func setQuorumConfig(wpConfig *config.Configuration, cfg *paramtable.WoodpeckerConfig) {
	setQuorumConfigWithCallbacks(wpConfig, cfg, true)
}

func setQuorumConfigWithCallbacks(wpConfig *config.Configuration, cfg *paramtable.WoodpeckerConfig, registerCallbacks bool) {
	q := &wpConfig.Woodpecker.Client.Quorum

	// Bind milvus' dynamic config as the runtime source for woodpecker's quorum
	// knobs. milvus is the authoritative config source, so the source always wins
	// (ok=true) over woodpecker's static YAML value. These params are
	// refreshable:"true", and woodpecker calls .Get() per segment when selecting a
	// quorum (woodpecker/quorum/discovery.go), so etcd config changes take effect on
	// the next segment with no restart.
	q.SelectStrategy.AffinityMode.WithSource(func() (string, bool) {
		return cfg.QuorumAffinityMode.GetValue(), true
	})
	q.SelectStrategy.Replicas.WithSource(func() (int, bool) {
		return cfg.QuorumReplicas.GetAsInt(), true
	})
	q.SelectStrategy.Strategy.WithSource(func() (string, bool) {
		return cfg.QuorumStrategy.GetValue(), true
	})

	// JSON-encoded knobs: parse on each read; on empty/parse failure return ok=false
	// so woodpecker falls back to its static (YAML default) value. No logging here
	// because .Get() is called per segment and would spam; format problems are
	// surfaced by the startup validation and change callbacks below instead.
	q.BufferPools.WithSource(func() ([]config.QuorumBufferPool, bool) {
		raw := cfg.QuorumBufferPools.GetValue()
		if raw == "" {
			return nil, false
		}
		var pools []config.QuorumBufferPool
		if err := json.Unmarshal([]byte(raw), &pools); err != nil {
			return nil, false
		}
		return pools, true
	})
	q.SelectStrategy.CustomPlacement.WithSource(func() ([]config.CustomPlacement, bool) {
		raw := cfg.QuorumCustomPlacement.GetValue()
		if raw == "" {
			return nil, false
		}
		var customPlacements []config.CustomPlacement
		if err := json.Unmarshal([]byte(raw), &customPlacements); err != nil {
			return nil, false
		}
		return customPlacements, true
	})

	// Validate the current JSON values once at startup (the change callbacks below
	// only fire on subsequent updates, not on the initial value). Invalid JSON only
	// warns; woodpecker falls back to its static default.
	if registerCallbacks {
		validateQuorumJSON("woodpecker quorum buffer pools", cfg.QuorumBufferPools.GetValue(), func(b []byte) error {
			var v []config.QuorumBufferPool
			return json.Unmarshal(b, &v)
		})
		validateQuorumJSON("woodpecker quorum custom placement", cfg.QuorumCustomPlacement.GetValue(), func(b []byte) error {
			var v []config.CustomPlacement
			return json.Unmarshal(b, &v)
		})
	}

	// Validate JSON format on config change. A non-nil error is logged once per
	// change by the param framework ("param change callback failed"); it does not
	// veto the change, so on bad JSON woodpecker simply falls back to its static
	// default on the next .Get().
	if !registerCallbacks {
		return
	}
	cfg.QuorumBufferPools.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
		if newValue == "" {
			return nil
		}
		var v []config.QuorumBufferPool
		if err := json.Unmarshal([]byte(newValue), &v); err != nil {
			return merr.Wrapf(err, "invalid quorum buffer pools JSON %q", newValue)
		}
		return nil
	})
	cfg.QuorumCustomPlacement.RegisterCallback(func(ctx context.Context, key, oldValue, newValue string) error {
		if newValue == "" {
			return nil
		}
		var v []config.CustomPlacement
		if err := json.Unmarshal([]byte(newValue), &v); err != nil {
			return merr.Wrapf(err, "invalid quorum custom placement JSON %q", newValue)
		}
		return nil
	})
}

// validateQuorumJSON parses a non-empty raw JSON config once and warns on failure.
func validateQuorumJSON(label, raw string, parse func([]byte) error) {
	if raw == "" {
		return
	}
	if err := parse([]byte(raw)); err != nil {
		// Quorum JSON can contain private seed addresses; parser errors may
		// also include input fragments. Keep only the declared configuration label.
		mlog.Warn(context.TODO(), "invalid quorum JSON config at startup, will fall back to static default",
			mlog.String("config", label))
	}
}

func getEtcdClient(ctx context.Context) (*clientv3.Client, error) {
	params := paramtable.Get()
	etcdConfig := &params.EtcdCfg

	etcdCli, err := etcd.CreateEtcdClient(
		etcdConfig.UseEmbedEtcd.GetAsBool(),
		etcdConfig.EtcdEnableAuth.GetAsBool(),
		etcdConfig.EtcdAuthUserName.GetValue(),
		etcdConfig.EtcdAuthPassword.GetValue(),
		etcdConfig.EtcdUseSSL.GetAsBool(),
		etcdConfig.Endpoints.GetAsStrings(),
		etcdConfig.EtcdTLSCert.GetValue(),
		etcdConfig.EtcdTLSKey.GetValue(),
		etcdConfig.EtcdTLSCACert.GetValue(),
		etcdConfig.EtcdTLSMinVersion.GetValue(),
		etcdConfig.ClientOptions()...,
	)
	if err != nil {
		mlog.Warn(ctx, "Woodpecker create connection to etcd failed", mlog.Err(err))
		return nil, err
	}
	return etcdCli, nil
}

// setClientOperationalConfig preserves the validated library defaults when overrides
// cannot represent a positive bound. Read bounds and backoff are coupled settings.
func setClientOperationalConfig(wpConfig *config.Configuration, cfg *paramtable.WoodpeckerConfig) {
	c := &wpConfig.Woodpecker.Client
	setMilliseconds := func(dst *config.DurationMilliseconds, item *paramtable.ParamItem) {
		if v := item.GetAsDurationByParse().Milliseconds(); v > 0 {
			*dst = config.NewDurationMillisecondsFromInt(int(v))
		}
	}
	setMilliseconds(&c.SegmentAppend.SendTimeout, &cfg.AppendSendTimeout)
	setMilliseconds(&c.Quorum.SelectNodesTimeout, &cfg.QuorumSelectNodesTimeout)
	setMilliseconds(&c.GRPC.DialTimeout, &cfg.ClientGRPCDialTimeout)
	active := cfg.ClientReadActiveTimeout.GetAsDurationByParse().Milliseconds()
	settled := cfg.ClientReadSettledTimeout.GetAsDurationByParse().Milliseconds()
	if active > 0 && settled >= active {
		c.SegmentRead.ActiveTimeout = config.NewDurationMillisecondsFromInt(int(active))
		c.SegmentRead.SettledTimeout = config.NewDurationMillisecondsFromInt(int(settled))
	}
	base := cfg.ClientGRPCBackoffBaseDelay.GetAsDurationByParse().Milliseconds()
	max := cfg.ClientGRPCBackoffMaxDelay.GetAsDurationByParse().Milliseconds()
	multiplier := cfg.ClientGRPCBackoffMultiplier.GetAsFloat()
	// Parse explicitly: GetAsFloat maps malformed input to zero, which is legal jitter.
	parsedJitter, jitterErr := strconv.ParseFloat(cfg.ClientGRPCBackoffJitter.GetValue(), 64)
	if base > 0 && max >= base && multiplier >= 1 && !math.IsInf(multiplier, 0) && jitterErr == nil && parsedJitter >= 0 && parsedJitter <= 1 {
		c.GRPC.ConnectBackoff = config.GRPCBackoffConfig{
			BaseDelay:  config.NewDurationMillisecondsFromInt(int(base)),
			MaxDelay:   config.NewDurationMillisecondsFromInt(int(max)),
			Multiplier: multiplier, Jitter: parsedJitter,
		}
	}
	if v := cfg.SkipRangeRefreshInterval.GetAsDurationByParse().Seconds(); v >= 1 {
		c.SkipRangeRefreshInterval = config.NewDurationSecondsFromInt(int(v))
	}
}
