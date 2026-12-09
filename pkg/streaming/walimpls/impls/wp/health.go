// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership. The ASF licenses this
// file to you under the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License. You may obtain a
// copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package wp

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/zilliztech/woodpecker/common/config"
	wpStorageClient "github.com/zilliztech/woodpecker/common/objectstorage"
	"github.com/zilliztech/woodpecker/meta"
	wpClient "github.com/zilliztech/woodpecker/woodpecker/client"
	"github.com/zilliztech/woodpecker/woodpecker/quorum"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const woodpeckerHealthProbeTimeout = 3 * time.Second

type serviceProbe interface {
	Probe(context.Context) ([]common.EPHealth, error)
	Close(context.Context)
}

var newServiceProbe = newNativeServiceProbe

// HealthCheck performs a bounded, read-only Woodpecker probe. Service mode
// uses Woodpecker's native metadata and quorum clients. Embedded modes check
// the local/object-storage layer and native metadata without starting another
// embedded logstore in the HTTP request path.
func HealthCheck(parent context.Context, clusterStatus *common.MQClusterStatus) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, woodpeckerHealthProbeTimeout)
	defer cancel()

	defer func() {
		if recovered := recover(); recovered != nil {
			clusterStatus.Health = false
			clusterStatus.Reason = "woodpecker health probe failed"
			markMembersUnhealthy(clusterStatus, clusterStatus.Reason)
		}
	}()

	cfg, err := newProbeConfig()
	if err != nil {
		setUnhealthy(clusterStatus, merr.Wrap(err, "build woodpecker health probe config"))
		return
	}

	var members []common.EPHealth
	if cfg.Woodpecker.Storage.IsStorageService() {
		probe, probeErr := newServiceProbe(ctx, cfg)
		if probeErr != nil {
			setUnhealthy(clusterStatus, probeErr)
			return
		}
		defer probe.Close(ctx)
		members, err = probe.Probe(ctx)
	} else {
		members, err = probeEmbedded(ctx, cfg)
	}
	if err != nil {
		clusterStatus.Members = members
		setUnhealthy(clusterStatus, err)
		return
	}
	if len(members) == 0 {
		setUnhealthy(clusterStatus, merr.WrapErrServiceUnavailableMsg("woodpecker returned no endpoint members"))
		return
	}

	clusterStatus.Health = true
	clusterStatus.Reason = ""
	clusterStatus.Members = members
}

func setUnhealthy(clusterStatus *common.MQClusterStatus, err error) {
	clusterStatus.Health = false
	clusterStatus.Reason = err.Error()
	markMembersUnhealthy(clusterStatus, clusterStatus.Reason)
}

func markMembersUnhealthy(clusterStatus *common.MQClusterStatus, reason string) {
	for i := range clusterStatus.Members {
		clusterStatus.Members[i].Health = false
		if clusterStatus.Members[i].Reason == "" {
			clusterStatus.Members[i].Reason = reason
		}
	}
}

func newProbeConfig() (*config.Configuration, error) {
	cfg, err := config.NewConfiguration()
	if err != nil {
		return nil, err
	}
	if err := setCustomWpProbeConfig(cfg, &paramtable.Get().WoodpeckerCfg); err != nil {
		return nil, err
	}
	if cfg.Woodpecker.Storage.RootPath == "default" {
		cfg.Woodpecker.Storage.RootPath = filepath.Join(
			paramtable.Get().LocalStorageCfg.Path.GetValue(),
			common.WoodpeckerRootPath,
		)
	}
	return cfg, nil
}

func newProbeEtcdClient(ctx context.Context) (*clientv3.Client, error) {
	return paramtable.Get().EtcdCfg.NewClient(ctx)
}

func newMetadataProvider(ctx context.Context, cfg *config.Configuration) (meta.MetadataProvider, *clientv3.Client, error) {
	etcdClient, err := newProbeEtcdClient(ctx)
	if err != nil {
		return nil, nil, merr.Wrap(err, "connect to etcd for woodpecker metadata probe")
	}
	metadata := meta.NewMetadataProvider(ctx, etcdClient, cfg)
	return metadata, etcdClient, nil
}

type nativeServiceProbe struct {
	metadata  meta.MetadataProvider
	etcd      *clientv3.Client
	pool      wpClient.LogStoreClientPool
	discovery quorum.QuorumDiscovery
}

func newNativeServiceProbe(ctx context.Context, cfg *config.Configuration) (serviceProbe, error) {
	metadata, etcdClient, err := newMetadataProvider(ctx, cfg)
	if err != nil {
		return nil, err
	}

	maxSendSize, maxRecvSize, _, _ := cfg.Woodpecker.ResolveClientGRPCMessageSizes()
	pool := wpClient.NewLogStoreClientPool(
		maxSendSize,
		maxRecvSize,
		wpClient.WithGRPCClientConfig(cfg.Woodpecker.Client.GRPC),
		wpClient.WithCallTimeouts(wpClient.CallTimeouts{
			SelectNodes: cfg.Woodpecker.Client.Quorum.SelectNodesTimeout.Duration.Duration(),
		}),
	)
	discovery, err := quorum.NewQuorumDiscovery(ctx, &cfg.Woodpecker.Client.Quorum, pool)
	if err != nil {
		_ = metadata.Close()
		_ = pool.Close(ctx)
		_ = etcdClient.Close()
		return nil, merr.Wrap(err, "initialize woodpecker quorum probe")
	}
	return &nativeServiceProbe{
		metadata:  metadata,
		etcd:      etcdClient,
		pool:      pool,
		discovery: discovery,
	}, nil
}

func (p *nativeServiceProbe) Probe(ctx context.Context) ([]common.EPHealth, error) {
	if _, err := p.metadata.GetVersionInfo(ctx); err != nil {
		return nil, merr.Wrap(err, "read woodpecker metadata version")
	}
	quorumInfo, err := p.discovery.SelectQuorum(ctx)
	if err != nil {
		return nil, merr.Wrap(err, "select woodpecker endpoint members")
	}
	if len(quorumInfo.GetNodes()) == 0 {
		return nil, merr.WrapErrServiceUnavailableMsg("woodpecker returned no endpoint members")
	}
	members := make([]common.EPHealth, 0, len(quorumInfo.GetNodes()))
	for _, endpoint := range quorumInfo.GetNodes() {
		if endpoint != "" {
			members = append(members, common.EPHealth{EP: endpoint, Health: true})
		}
	}
	return members, nil
}

func (p *nativeServiceProbe) Close(ctx context.Context) {
	_ = p.discovery.Close(ctx)
	_ = p.pool.Close(ctx)
	_ = p.metadata.Close()
	_ = p.etcd.Close()
}

func probeEmbedded(ctx context.Context, cfg *config.Configuration) ([]common.EPHealth, error) {
	endpoint := embeddedEndpoint(cfg)
	members := []common.EPHealth{{EP: endpoint, Health: false}}

	if cfg.Woodpecker.Storage.IsStorageLocal() {
		if err := checkReadableDirectory(cfg.Woodpecker.Storage.RootPath); err != nil {
			return members, err
		}
	} else if cfg.Woodpecker.Storage.IsStorageMinio() {
		cfg.Minio.CreateBucket = false
		storageClient, err := wpStorageClient.NewObjectStorage(ctx, cfg)
		if err != nil {
			return members, merr.Wrap(err, "connect to woodpecker object storage")
		}
		if err := storageClient.WalkWithObjects(ctx, cfg.Minio.BucketName, cfg.Minio.RootPath, false,
			func(*wpStorageClient.ChunkObjectInfo) bool { return false }, "health", "woodpecker"); err != nil {
			return members, merr.Wrap(err, "probe woodpecker object storage")
		}
	} else {
		return members, merr.WrapErrServiceInternalMsg("unsupported embedded woodpecker storage type %q", cfg.Woodpecker.Storage.Type)
	}

	metadata, etcdClient, err := newMetadataProvider(ctx, cfg)
	if err != nil {
		return members, err
	}
	defer func() {
		_ = metadata.Close()
		_ = etcdClient.Close()
	}()
	if _, err := metadata.GetVersionInfo(ctx); err != nil {
		return members, merr.Wrap(err, "read embedded woodpecker metadata version")
	}
	members[0].Health = true
	return members, nil
}

func checkReadableDirectory(path string) error {
	if path == "" {
		return merr.WrapErrServiceInternalMsg("woodpecker local storage path is empty")
	}
	info, err := os.Stat(path)
	if err != nil {
		return merr.Wrap(err, "stat woodpecker local storage path")
	}
	if !info.IsDir() {
		return merr.WrapErrServiceInternalMsg("woodpecker local storage path is not a directory")
	}
	dir, err := os.Open(path)
	if err != nil {
		return merr.Wrap(err, "open woodpecker local storage path")
	}
	_, readErr := dir.Readdirnames(1)
	closeErr := dir.Close()
	if readErr != nil && readErr != io.EOF {
		return merr.Wrap(readErr, "read woodpecker local storage path")
	}
	if closeErr != nil {
		return merr.Wrap(closeErr, "close woodpecker local storage path")
	}
	return nil
}

func embeddedEndpoint(cfg *config.Configuration) string {
	if cfg.Woodpecker.Storage.IsStorageLocal() {
		return cfg.Woodpecker.Storage.RootPath
	}
	return fmt.Sprintf("%s:%d", cfg.Minio.Address, cfg.Minio.Port)
}

var _ serviceProbe = (*nativeServiceProbe)(nil)
