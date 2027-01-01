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

package fileresource

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// AcquireTextMatch pins the file resources needed by native text indexes.
// The caller must hold the result for the lifetime of its native consumer.
func AcquireTextMatch(ctx context.Context, schema *schemapb.CollectionSchema) (*Resources, error) {
	if !IsPullEnabled() {
		return &Resources{}, nil
	}
	params := textMatchParams(schema)
	if len(params) == 0 {
		return &Resources{}, nil
	}
	return Acquire(ctx, schema.GetFileResourceIds(), params...)
}

// HasTextMatch includes local analyzers, which can also load dictionaries.
func HasTextMatch(schema *schemapb.CollectionSchema) bool {
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		if typeutil.IsTextMatchEnabled(field) {
			return true
		}
	}
	return false
}

func textMatchParams(schema *schemapb.CollectionSchema) []string {
	var params []string
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		if !typeutil.IsTextMatchEnabled(field) {
			continue
		}
		if value, ok := common.GetStringValue(field.GetTypeParams(), common.AnalyzerParamKey); ok && value != "" && value != "{}" {
			params = append(params, value)
		}
	}
	return params
}
