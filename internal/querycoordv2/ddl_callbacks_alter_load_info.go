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

	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// alterLoadConfigV2AckCallback is called when the put load config message is acknowledged
func (s *Server) alterLoadConfigV2AckCallback(ctx context.Context, result message.BroadcastResultAlterLoadConfigMessageV2) error {
	if err := s.qviewsRuntime.loadManager.UpdateLoadConfig(ctx, result); err != nil {
		return err
	}
	if pin := result.Message.MustBody().GetPin(); pin != nil && (pin.GetExpired() || pin.GetDurationMs() == 0) {
		s.qviewsRuntime.shardViewRegistry.RevokeCachePins(result.Message.Header().GetCollectionId())
	}
	return nil
}

// applyLoadConfig is shared by AlterLoadConfig and CreatePartition callbacks.
func (s *Server) applyLoadConfig(ctx context.Context, header *messagespb.AlterLoadConfigMessageHeader) error {
	return s.qviewsRuntime.loadManager.ApplyLoadConfig(ctx, header)
}
