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

package grpcproxy

import (
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type viewQueryClientSetter interface {
	SetViewQueryClient(queryclient.Client)
}
type queryViewHost interface {
	QueryViewOptions() []queryclient.StandaloneOption
}

func (s *Server) initViewQueryClient(setter viewQueryClientSetter) error {
	host, ok := s.proxy.(queryViewHost)
	if !ok {
		return merr.WrapErrServiceInternalMsg("proxy does not supply query client dependencies")
	}
	client, err := queryclient.NewStandaloneClient(queryclient.StandaloneConfig{
		Config:     queryclient.Config{NodeID: paramtable.GetNodeID(), ClusterID: paramtable.Get().CommonCfg.ClusterPrefix.GetValue(), RuntimeConfig: queryclient.CurrentRuntimeConfig},
		EtcdClient: s.etcdCli, MixCoordClient: s.mixCoordClient, WALAccesser: streaming.WAL(),
	}, host.QueryViewOptions()...)
	if err != nil {
		return err
	}
	setter.SetViewQueryClient(client)
	s.viewQueryClientClose = client.Close
	return nil
}

func (s *Server) closeViewQueryClient() {
	if s.viewQueryClientClose != nil {
		s.viewQueryClientClose()
		s.viewQueryClientClose = nil
	}
}
