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

package querycoordv2

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Used by the instrumented List/Cancel test build.
func runningRequestAutoLoadGate(collectionID int64) string {
	gate := fmt.Sprintf("/tmp/milvus-go-rr-autoload-%d", collectionID)
	if _, err := os.Stat(gate + "/armed"); err != nil {
		return ""
	}
	return gate
}

func holdRunningRequestAutoLoad(ctx context.Context, gate string) error {
	if gate == "" {
		return nil
	}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(40 * time.Second)
	defer timer.Stop()
	for {
		if _, err := os.Stat(gate + "/release"); err == nil {
			return nil
		}
		if _, err := os.Stat(gate + "/armed"); os.IsNotExist(err) {
			return context.Canceled
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-timer.C:
			return context.DeadlineExceeded
		case <-ticker.C:
		}
	}
}

func writeRunningRequestAutoLoadEvent(gate, event string, canceled bool) error {
	f, err := os.OpenFile(gate+"/events", os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "open auto-load checkpoint")
	}
	writeErr := json.NewEncoder(f).Encode(map[string]any{"event": event, "canceled": canceled})
	closeErr := f.Close()
	if writeErr != nil {
		return merr.WrapErrServiceInternalErr(writeErr, "write auto-load checkpoint")
	}
	if closeErr != nil {
		return merr.WrapErrServiceInternalErr(closeErr, "close auto-load checkpoint")
	}
	return nil
}
