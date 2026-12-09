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
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/common"
)

const rocksmqHealthProbeTimeout = 3 * time.Second

// HealthCheck probes the process-local RocksMQ instance without opening another
// RocksDB handle. Opening the configured path a second time would contend with
// the handle used by normal producers and consumers and report a false lock
// failure on every healthy process.
func HealthCheck(ctx context.Context, path string) (status common.ClusterStatus) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, rocksmqHealthProbeTimeout)
	defer cancel()

	status.Members = []common.EPHealth{{EP: "local"}}
	setFailure := func(reason string) {
		status.Health = false
		status.Reason = reason
		status.Members[0].Reason = reason
	}

	defer func() {
		if recovered := recover(); recovered != nil {
			setFailure("rocksmq health probe failed")
		}
	}()

	if path == "" {
		setFailure("rocksmq path is empty")
		return status
	}
	info, err := os.Stat(path)
	if err != nil {
		setFailure(fmt.Sprintf("rocksmq path is not readable: %v", err))
		return status
	}
	if !info.IsDir() {
		setFailure("rocksmq path is not a directory")
		return status
	}
	dir, err := os.Open(path)
	if err != nil {
		setFailure(fmt.Sprintf("rocksmq path cannot be opened: %v", err))
		return status
	}
	_, readErr := dir.Readdirnames(1)
	closeErr := dir.Close()
	if readErr != nil && readErr != io.EOF {
		setFailure(fmt.Sprintf("rocksmq path cannot be read: %v", readErr))
		return status
	}
	if closeErr != nil {
		setFailure(fmt.Sprintf("rocksmq path cannot be closed: %v", closeErr))
		return status
	}
	if err := ctx.Err(); err != nil {
		setFailure(fmt.Sprintf("rocksmq health probe timed out: %v", err))
		return status
	}

	rmq := Rmq
	if rmq == nil {
		setFailure("rocksmq instance is not initialized")
		return status
	}
	if err := lockWithContext(ctx, rmq.storeMu); err != nil {
		setFailure(fmt.Sprintf("rocksmq health probe timed out: %v", err))
		return status
	}
	defer rmq.storeMu.Unlock()
	if rmq.isClosed() {
		setFailure(RmqNotServingErrMsg)
		return status
	}
	if rmq.kv == nil {
		setFailure("rocksmq metadata store is not initialized")
		return status
	}
	if _, err := rmq.kv.HasPrefix(ctx, TopicIDTitle); err != nil {
		setFailure(fmt.Sprintf("rocksmq metadata probe failed: %v", err))
		return status
	}
	if err := ctx.Err(); err != nil {
		setFailure(fmt.Sprintf("rocksmq health probe timed out: %v", err))
		return status
	}

	status.Health = true
	status.Members[0].Health = true
	return status
}

func lockWithContext(ctx context.Context, mu *sync.Mutex) error {
	if mu.TryLock() {
		return nil
	}

	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if mu.TryLock() {
				return nil
			}
		}
	}
}
