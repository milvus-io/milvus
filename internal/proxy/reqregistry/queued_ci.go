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
	"path/filepath"
	"regexp"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var queuedCICollection = regexp.MustCompile(`^running_requests_l1_[0-9a-f]{32}$`)

// Registry.requestID encodes proxy ID, start time and sequence.
var checkpointRequestID = regexp.MustCompile(`^-?[0-9]+--?[0-9a-z]+-[0-9a-z]+$`)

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
	if err := publishCheckpointFile(reached, []byte(info.RequestID)); err != nil {
		if os.IsExist(err) {
			data, readErr := readCheckpointFile(reached)
			if os.IsNotExist(readErr) || (readErr == nil && checkpointRequestID.Match(data)) {
				return
			}
			err = readErr
			if err == nil {
				err = merr.WrapErrServiceInternalMsg("invalid T04 checkpoint %s", reached)
			}
		}

		mlog.Warn(ctx, "failed to publish T04 checkpoint", mlog.String("requestID", info.RequestID), mlog.Err(err))
		return
	}
	defer removeCheckpointFile(reached)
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

func removeCheckpointFile(path string) {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		mlog.Warn(context.TODO(), "failed to remove checkpoint file", mlog.Err(err))
	}
}

// A name collision is only benign when the first publisher left a receipt.
func readCheckpointFile(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, merr.WrapErrServiceInternalMsg("invalid checkpoint file %s", path)
	}
	return os.ReadFile(path)
}

// Publish atomically without overwriting the first request's receipt.
func publishCheckpointFile(name string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(name), "milvus-rr-event-*")
	if err != nil {
		return err
	}
	defer removeCheckpointFile(f.Name())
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
