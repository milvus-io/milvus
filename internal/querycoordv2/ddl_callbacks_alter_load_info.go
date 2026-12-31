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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// alterLoadConfigV2AckCallback is called when the put load config message is acknowledged
func (s *Server) alterLoadConfigV2AckCallback(ctx context.Context, result message.BroadcastResultAlterLoadConfigMessageV2) error {
	header := result.Message.Header()
	coll, _ := s.metaView.GetCollection(header.GetCollectionId())
	if skip, err := coll.CheckRestoreDDL(ctx, result.Message.MessageType()); skip || err != nil {
		return err
	}
	if !coll.IsCreated() {
		mlog.Info(ctx, "skipping load config replay for unavailable collection", mlog.FieldCollectionID(header.GetCollectionId()))
		return nil
	}
	// A 3.0 broadcast has no required_fields. Only in that format does
	// an empty load_fields mean schema defaults instead of no preloads.
	if len(header.GetRequiredFields()) == 0 && coll.Schema != nil {
		if required := loadmgr.RequiredFieldsForSchema(coll.Schema); len(required) > 0 {
			var ids []int64
			for _, field := range header.GetLoadFields() {
				ids = append(ids, field.GetFieldId())
			}
			header = proto.Clone(header).(*messagespb.AlterLoadConfigMessageHeader)
			header.RequiredFields = loadmgr.FieldsToMessage(required)
			header.LoadFields = nil
			for _, id := range loadmgr.PreloadFieldIDsForSchema(coll.Schema, ids) {
				header.LoadFields = append(header.LoadFields, &messagespb.LoadFieldConfig{FieldId: id})
			}
		}
	}
	return s.applyLoadConfig(ctx, header)
}

// applyLoadConfig is shared by AlterLoadConfig and CreatePartition callbacks.
func (s *Server) applyLoadConfig(ctx context.Context, header *messagespb.AlterLoadConfigMessageHeader) error {
	return s.qviewsRuntime.loadManager.ApplyLoadConfig(ctx, header)
}
