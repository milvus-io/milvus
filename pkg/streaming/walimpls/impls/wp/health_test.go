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
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zilliztech/woodpecker/common/config"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type fakeServiceProbe struct {
	members []common.EPHealth
	err     error
	closed  bool
}

func (p *fakeServiceProbe) Probe(context.Context) ([]common.EPHealth, error) {
	return p.members, p.err
}

func (p *fakeServiceProbe) Close(context.Context) {
	p.closed = true
}

func withServiceProbe(t *testing.T, factory func(context.Context, *config.Configuration) (serviceProbe, error)) {
	t.Helper()
	params := paramtable.Get()
	oldStorageType := params.WoodpeckerCfg.StorageType.SwapTempValue("service")
	t.Cleanup(func() { params.WoodpeckerCfg.StorageType.SwapTempValue(oldStorageType) })
	oldFactory := newServiceProbe
	newServiceProbe = factory
	t.Cleanup(func() { newServiceProbe = oldFactory })
}

func TestHealthCheckServiceFailureAndRecovery(t *testing.T) {
	call := 0
	var probes []*fakeServiceProbe
	withServiceProbe(t, func(context.Context, *config.Configuration) (serviceProbe, error) {
		call++
		probe := &fakeServiceProbe{}
		if call == 1 {
			probe.err = errors.New("woodpecker endpoint unavailable")
		} else {
			probe.members = []common.EPHealth{{EP: "127.0.0.1:18080", Health: true}}
		}
		probes = append(probes, probe)
		return probe, nil
	})

	first := &common.MQClusterStatus{}
	HealthCheck(context.Background(), first)
	require.False(t, first.Health)
	require.Contains(t, first.Reason, "unavailable")
	require.True(t, probes[0].closed)

	second := &common.MQClusterStatus{}
	HealthCheck(context.Background(), second)
	require.True(t, second.Health, second.Reason)
	require.Equal(t, "127.0.0.1:18080", second.Members[0].EP)
	require.True(t, probes[1].closed)
}

func TestHealthCheckServiceProbePanicBecomesUnhealthy(t *testing.T) {
	withServiceProbe(t, func(context.Context, *config.Configuration) (serviceProbe, error) {
		return &panicServiceProbe{}, nil
	})

	status := &common.MQClusterStatus{}
	HealthCheck(context.Background(), status)
	require.False(t, status.Health)
	require.Contains(t, status.Reason, "probe failed")
}

type panicServiceProbe struct{}

func (*panicServiceProbe) Probe(context.Context) ([]common.EPHealth, error) {
	panic("test panic")
}

func (*panicServiceProbe) Close(context.Context) {}

func TestProbeEmbeddedMissingLocalPath(t *testing.T) {
	cfg, err := config.NewConfiguration()
	require.NoError(t, err)
	cfg.Woodpecker.Storage.Type = "local"
	cfg.Woodpecker.Storage.RootPath = filepath.Join(t.TempDir(), "missing")

	members, err := probeEmbedded(context.Background(), cfg)
	require.Error(t, err)
	require.Len(t, members, 1)
	require.False(t, members[0].Health)
}

func TestProbeEmbeddedReadsEmptyLocalDirectory(t *testing.T) {
	cfg, err := config.NewConfiguration()
	require.NoError(t, err)
	cfg.Woodpecker.Storage.Type = "local"
	cfg.Woodpecker.Storage.RootPath = t.TempDir()

	// The path check itself is read-only. Metadata availability is injected at
	// the HTTP boundary in service-mode tests, while this case pins the local
	// filesystem behavior without starting an embedded logstore.
	require.NoError(t, checkReadableDirectory(cfg.Woodpecker.Storage.RootPath))
}
