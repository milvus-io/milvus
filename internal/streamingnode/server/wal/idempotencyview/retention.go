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

package idempotencyview

import (
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// RetentionConfig is shared by startup selection and the live PChannel cache.
// MinCount is a live capacity preference, not a recovery requirement.
type RetentionConfig struct {
	TTL      time.Duration
	MaxSize  int
	MinCount int
}

// Cutoff returns the last TimeTick whose physical millisecond is expired.
func Cutoff(now time.Time, ttl time.Duration) uint64 {
	if ttl > 0 {
		t := now.Add(-ttl)
		if t.UnixMilli() >= 0 {
			return tsoutil.ComposeTSByTime(t.Truncate(time.Millisecond).Add(time.Millisecond)) - 1
		}
	}
	return 0
}

// CurrentTTL is shared by live lookups, expiry, recovery and Summary GC.
func CurrentTTL() time.Duration {
	ttl := paramtable.Get().StreamingCfg.IdempotencyTTLPerPChannel.GetAsDurationByParse()
	if ttl <= 0 {
		return time.Minute
	}
	return ttl
}

func LoadRetentionConfig() RetentionConfig {
	params := &paramtable.Get().StreamingCfg
	ttl := CurrentTTL()
	maxSize := int(params.IdempotencyMaxSizePerPChannel.GetAsSize())
	if maxSize <= 0 {
		maxSize = 64 * 1024 * 1024
	}
	return RetentionConfig{
		TTL: ttl, MaxSize: maxSize,
		MinCount: max(0, params.IdempotencyBestEffortMinCountPerVChannel.GetAsInt()),
	}
}
