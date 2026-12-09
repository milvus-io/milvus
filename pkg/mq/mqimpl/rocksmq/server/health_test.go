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

package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tecbot/gorocksdb"
)

func installHealthRocksMQ(t *testing.T, path string) {
	t.Helper()
	old := Rmq
	rmq, err := NewRocksMQ(path)
	require.NoError(t, err)
	Rmq = rmq
	t.Cleanup(func() {
		rmq.Close()
		Rmq = old
	})
}

func TestHealthCheckMissingPath(t *testing.T) {
	status := HealthCheck(context.Background(), filepath.Join(t.TempDir(), "missing"))
	require.False(t, status.Health)
	require.Contains(t, status.Reason, "not readable")
	require.Len(t, status.Members, 1)
	require.False(t, status.Members[0].Health)
}

func TestHealthCheckHealthyAndRecoversAfterPathRestored(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rdb_data")
	installHealthRocksMQ(t, path)

	healthy := HealthCheck(context.Background(), path)
	require.True(t, healthy.Health, healthy.Reason)
	require.True(t, healthy.Members[0].Health)

	moved := path + "-moved"
	require.NoError(t, os.Rename(path, moved))
	unhealthy := HealthCheck(context.Background(), path)
	require.False(t, unhealthy.Health)

	require.NoError(t, os.Rename(moved, path))
	recovered := HealthCheck(context.Background(), path)
	require.True(t, recovered.Health, recovered.Reason)
}

func TestHealthCheckHonorsContextWhileStoreLockIsHeld(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rdb_data")
	installHealthRocksMQ(t, path)

	Rmq.storeMu.Lock()
	defer Rmq.storeMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	status := HealthCheck(ctx, path)
	require.False(t, status.Health)
	require.Contains(t, status.Reason, "timed out")
	require.False(t, status.Members[0].Health)
}

func TestHealthCheckDoesNotReopenLiveDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rdb_data")
	installHealthRocksMQ(t, path)

	// A second opener must fail because the live process owns the RocksDB lock.
	options := gorocksdb.NewDefaultOptions()
	options.SetCreateIfMissing(true)
	defer options.Destroy()
	_, err := gorocksdb.OpenDb(options, path)
	require.Error(t, err)

	status := HealthCheck(context.Background(), path)
	require.True(t, status.Health, status.Reason)
}
