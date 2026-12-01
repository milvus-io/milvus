// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package queryclient

import (
	"io"
	"sync/atomic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// completedQueryStream transfers one committed vchannel result to the shared
// final reducer. Close can race Recv and releases an unconsumed payload.
type completedQueryStream struct {
	result atomic.Pointer[internalpb.RetrieveResults]
}

func newCompletedQueryStream(result *internalpb.RetrieveResults) *completedQueryStream {
	s := &completedQueryStream{}
	s.result.Store(result)
	return s
}

func (s *completedQueryStream) Recv() (*internalpb.RetrieveResults, error) {
	if result := s.result.Swap(nil); result != nil {
		return result, nil
	}
	return nil, io.EOF
}
func (s *completedQueryStream) Close() error { s.result.Store(nil); return nil }
func (s *completedQueryStream) Interrupt() (*internalpb.RetrieveResults, error) {
	return nil, merr.WrapErrServiceUnimplemented(status.Error(codes.Unimplemented, "completed Query stream does not support interruption"))
}
