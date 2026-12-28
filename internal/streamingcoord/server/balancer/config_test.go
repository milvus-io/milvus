// Copyright 2026 LF AI & Data foundation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package balancer_test

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Existing balancer tests exercise UpdateBalancePolicy; it now requires a
// durable config source instead of a process-local ParamItem override.
func setupBalancerConfigSource(t *testing.T) *clientv3.Client {
	t.Helper()
	paramtable.Init()
	client := etcd.NewTestClient(t)
	prefix := "wal-balance-config-" + funcutil.GenRandomStr()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := client.Delete(ctx, prefix+"/", clientv3.WithPrefix())
		require.NoError(t, err)
	})
	base := paramtable.NewBaseTable(paramtable.SkipRemote(true))
	t.Cleanup(base.Manager().Close)
	params := &paramtable.ComponentParam{}
	params.Init(base)
	// Session/version-protection fixtures must share the isolated config root.
	// Writing sessions under by-dev can stop concurrently running components.
	require.NoError(t, base.Save(params.EtcdCfg.RootPath.Key, prefix))
	get := mockey.Mock(paramtable.Get).Return(params).Build()
	t.Cleanup(func() { get.UnPatch() })
	getBase := mockey.Mock(paramtable.GetBaseTable).Return(base).Build()
	t.Cleanup(func() { getBase.UnPatch() })
	source, err := config.NewEtcdSource(client, &config.EtcdInfo{KeyPrefix: prefix, RefreshInterval: time.Hour})
	require.NoError(t, err)
	require.NoError(t, base.Manager().AddSource(source))
	return client
}
