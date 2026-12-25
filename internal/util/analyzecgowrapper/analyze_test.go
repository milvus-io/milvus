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

package analyzecgowrapper

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
)

func TestAnalyzeAppliesPluginContext(t *testing.T) {
	info := &clusteringpb.AnalyzeInfo{
		FieldSchema: &schemapb.FieldSchema{DataType: schemapb.DataType_Int64},
		StorageConfig: &clusteringpb.StorageConfig{
			RootPath:    t.TempDir(),
			StorageType: "local",
		},
	}

	analyze, err := Analyze(context.Background(), info, nil)
	require.ErrorContains(t, err, "invalid data type")
	// Must be an untyped nil interface (require.Nil would also accept a typed
	// nil pointer), otherwise analyzeTask.Reset calls Delete on a nil receiver.
	require.True(t, analyze == nil, "failed Analyze must return a nil CodecAnalyze interface")

	analyze, err = Analyze(context.Background(), info, &indexcgopb.StoragePluginContext{
		EncryptionZoneId: 17,
		CollectionId:     23,
		EncryptionKey:    "unsafe-key",
	})
	require.ErrorContains(t, err, "failed to get cipher plugin")
	require.True(t, analyze == nil, "failed Analyze must return a nil CodecAnalyze interface")
}
