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

package reqregistry

import (
	"context"
	"os"
	"regexp"
	"time"
)

var queuedCICollection = regexp.MustCompile(`^running_requests_l1_[0-9a-f]{32}$`)

// Hold registration only after the entry is visible to List.
func holdQueuedQueryForCI(ctx context.Context, entry *Entry) {
	if os.Getenv("RR_CHECKPOINTS") != "1" {
		return
	}
	info := entry.Snapshot(time.Now())
	if info.Type != TypeQuery || info.State != StateQueued || !queuedCICollection.MatchString(info.CollectionName) {
		return
	}
	holdT04(ctx, info, "/tmp/milvus-rr-t04-queued-")
}

// HoldRunningForTest pauses the registered RPC before its answer is fixed.
// This is not evidence that a native scan is still executing.
func (entry *Entry) HoldRunningForTest(ctx context.Context) {
	if entry == nil || os.Getenv("RR_CHECKPOINTS") != "1" {
		return
	}
	info := entry.Snapshot(time.Now())
	if info.Type != TypeSearch || info.State != StateRunning || !queuedCICollection.MatchString(info.CollectionName) {
		return
	}
	holdT04(ctx, info, "/tmp/milvus-rr-t04-")
}

func holdT04(ctx context.Context, info Info, prefix string) {
	gate := prefix + info.CollectionName
	if _, err := os.Stat(gate + ".armed"); err != nil {
		return
	}
	reached := gate + ".reached"
	if !publishCheckpoint(reached, []byte(info.RequestID)) {
		return
	}
	defer os.Remove(reached)
	deadline := time.NewTimer(35 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			// An operator cancel must remain observable until the test releases
			// the RPC. A disconnected caller without that cause can leave now.
			if CancelCause(ctx) == nil {
				return
			}
			ctx = context.WithoutCancel(ctx)
		case <-deadline.C:
			return
		case <-ticker.C:
			if _, err := os.Stat(gate + ".armed"); err != nil {
				return
			}
		}
	}
}

// publishCheckpoint publishes a complete event once. Concurrent requests must
// never overwrite a receipt already owned by a different request.
func publishCheckpoint(name string, data []byte) bool {
	return publishCheckpointFile(name, data) == nil
}

func publishCheckpointFile(name string, data []byte) error {
	f, err := os.CreateTemp("/tmp", "milvus-rr-event-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Link(f.Name(), name)
}
