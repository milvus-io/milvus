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

// Package etcdtest shares configuration between tagged helpers and untagged etcd tests.
package etcdtest

import (
	"fmt"
	"net/url"
	"time"

	"go.etcd.io/etcd/server/v3/embed"
)

const ReadyTimeout = 30 * time.Second

// NewConfig uses separate URL slices for each listener and advertisement.
// Zero ports are only for a single member accessed via its bound listeners.
// The advertised addresses are not updated when the OS assigns the ports.
func NewConfig(dir string, clientPort, peerPort int) *embed.Config {
	loopback := func(port int) []url.URL {
		return []url.URL{{Scheme: "http", Host: fmt.Sprintf("127.0.0.1:%d", port)}}
	}
	cfg := embed.NewConfig()
	cfg.Dir = dir
	cfg.LogLevel = "error"
	cfg.ListenClientUrls = loopback(clientPort)
	cfg.ListenPeerUrls = loopback(peerPort)
	cfg.AdvertiseClientUrls = loopback(clientPort)
	cfg.AdvertisePeerUrls = loopback(peerPort)
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	return cfg
}
